# SPDX-License-Identifier: GPL-3.0-or-later
"""수집 화면. 조회와 주기 저장은 common ``CollectionConsole``이, 반영은 ``ScheduleApplier``가 한다.

여기에는 Weather의 것만 있다: 수집 설명, 하루 호출 수, 표, 공유 Dagster 호출과 실패 알림.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from typing import TYPE_CHECKING, Any

from kortravelcommon.collection_spec import CollectionTargets
from kortravelcommon.ops.action_handler import ActionAccess, ActionDecision
from kortravelcommon.ops.collection_console import CollectionConsole
from kortravelcommon.ops.models import OpsActionRequest, OpsActionTarget
from kortravelcommon.ops.resources import read_available_memory
from kortravelcommon.schedule_apply import ScheduleApplier
from kortravelcommon.schedule_settings import ScheduleSetting, mark_applied, read_settings

from kortravelweather.address_refresh import address_repository, address_source, configured
from kortravelweather.collection_catalog import (
    ADDRESS_REFRESH,
    collection_catalog,
    daily_budgets,
)
from kortravelweather.repository import COLLECTION_LOAD_TABLES, SCHEDULE_SETTINGS_TABLE

from .ops_dagster import LOCATION

if TYPE_CHECKING:
    from kortravelcommon.ops.action_store import ActionRecord, ActionStore
    from sqlalchemy.ext.asyncio import AsyncEngine

    from kortravelweather.settings import WeatherSettings

    from .ops_graphql import OpsDagster
    from .ops_resources import WeatherResources

_LOGGER = logging.getLogger(__name__)
_HOST = "odroid"
#: 같은 Dagster를 쓰는 앱. 시간표에서 다른 앱의 수집을 구분해 보인다.
_APP_LABELS = {
    LOCATION: "날씨",
    "kor-travel-transport": "교통",
    "kortravelgeo_dagster.definitions": "주소",
}
#: 코드 위치를 다시 읽는 데 걸리는 시간. 다른 GraphQL 호출은 ``OpsDagster``의 제한을 쓴다.
_RELOAD_SECONDS = 25
#: BFF가 30초에 끊으므로 그 전에 "저장했고 반영을 기다린다"고 답한다. 1분마다 도는 대조가 잇는다.
_APPLY_SECONDS = 20


def _address_targets(settings: WeatherSettings) -> CollectionTargets:
    """감지기와 같은 규칙으로 센다. 주소 키가 없으면 감지기가 멈추므로 대상도 0이다.

    자동 갱신을 꺼도 손으로 시작한 갱신이 도는 동안에는 대상이 있다. 그때는 까닭을 적지 않는다.
    """
    with address_repository(settings) as repository:
        if not configured(settings, repository.engine):
            return CollectionTargets(count=0, due=0, none_reason="인증키를 넣지 않음")
        found = address_source(repository).targets(automatic=settings.address_refresh_auto_enabled)
    if found.count == 0 and not settings.address_refresh_auto_enabled:
        return replace(found, none_reason="자동 갱신을 꺼 둠")
    return found


class WeatherCollections:
    def __init__(
        self,
        settings: WeatherSettings,
        *,
        engine: AsyncEngine,
        dagster: OpsDagster,
        resources: WeatherResources,
        audit: ActionStore,
    ) -> None:
        self._engine, self._dagster = engine, dagster
        catalog = collection_catalog(settings)
        self._schedules = frozenset(spec.schedule for spec in catalog.specs)
        #: 반영이 거듭 실패했을 때 운영자에게 알리는 함수. 브리지가 Telegram을 켰을 때만 있다.
        self.notify: Callable[[str], Awaitable[object]] | None = None
        # Dagster 주소가 없으면 저장한 주기를 반영할 수 없으므로 보기만 한다.
        self.applier = ScheduleApplier(
            self._graphql, location=LOCATION, read=self._read, mark=self._mark,
            on_failure=self._failed,
        ) if settings.ops_dagster_origin else None
        budgets = daily_budgets(catalog)
        prometheus = settings.ops_prometheus_url

        async def memory() -> Sequence[tuple[datetime, int]]:
            assert prometheus is not None
            return await read_available_memory(resources.client, prometheus, _HOST)

        self.console = CollectionConsole(
            catalog,
            location=LOCATION,
            graphql=self._graphql,
            engine=lambda: engine,
            settings_table=SCHEDULE_SETTINGS_TABLE,
            load_tables=COLLECTION_LOAD_TABLES,
            applier=self.applier,
            audit=audit,
            resources=resources,
            host=_HOST,
            app_labels=_APP_LABELS,
            budgets=lambda: budgets,
            targets={ADDRESS_REFRESH: lambda: asyncio.to_thread(_address_targets, settings)},
            memory_history=memory if prometheus else None,
            apply_seconds=_APPLY_SECONDS,
        )

    async def _graphql(self, query: str, variables: Mapping[str, object]) -> dict[str, Any]:
        reload = "reloadRepositoryLocation" in query
        return await self._dagster.request(
            query, variables, **({"seconds": _RELOAD_SECONDS} if reload else {})
        )

    async def _read(self) -> dict[str, ScheduleSetting]:
        async with self._engine.begin() as conn:
            return await conn.run_sync(lambda sync: read_settings(sync, SCHEDULE_SETTINGS_TABLE))

    async def _mark(self, schedule: str, revision: int, cron: str) -> bool:
        async with self._engine.begin() as conn:
            return await conn.run_sync(lambda sync: mark_applied(
                sync, SCHEDULE_SETTINGS_TABLE, schedule=schedule, revision=revision, cron=cron,
            ))

    async def _failed(self, location: str) -> None:
        _LOGGER.error("weather schedule settings are not applied location=%s", location)
        if self.notify is not None:
            await self.notify(
                "[날씨] 저장한 수집 주기를 반영하지 못했습니다. 수집 화면에서 확인하세요."
            )

    def validate(self, body: OpsActionRequest) -> str | None:
        """거절 코드. 이 앱의 수집이 아니면 대상 오류로 답한다."""
        if body.target.id not in self._schedules:
            return "INVALID_ACTION_TARGET"
        return self.console.validate(body)

    async def decide(self, record: ActionRecord, *, recover: bool) -> ActionDecision:
        if recover:
            # 저장되지 않은 것이 확인되면(None) 다시 저장한다. 번호를 견주므로 두 번 바뀌지 않는다.
            seen = await self.console.observe(record)
            if seen is not None:
                return seen if seen.result == "accepted" else _NEEDS_OPERATOR
        decision = await self.console.execute(
            ActionAccess(record.actor, frozenset(), frozenset(), all_actors=False),
            OpsActionRequest(
                action=record.action,
                target=OpsActionTarget(kind=record.target_kind, id=record.target_id),
                reason=record.reason,
                params=record.params,
            ),
        )
        return _NEEDS_OPERATOR if recover and decision.result == "blocked" else decision


_NEEDS_OPERATOR = ActionDecision("blocked", "RECOVERY_NEEDS_OPERATOR")
