# SPDX-License-Identifier: GPL-3.0-or-later
"""Audited administrator actions for the Weather console."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter, Header, Request
from fastapi.responses import JSONResponse
from kortravelcommon.dagster_diagnostics import UNFINISHED_RUN_STATUSES
from kortravelcommon.dagster_ops import supports_full_reexecution
from kortravelcommon.ops.action_handler import ActionAccess, ActionDecision, shown_effect
from kortravelcommon.ops.action_store import REPLAY_HEADERS, ActionRecord, ActionStore
from kortravelcommon.ops.actions import (
    check_confirmation,
    dagster_submission_key,
    force_terminate_phrase,
    parse_idempotency_key,
    result_http_status,
    run_tags,
)
from kortravelcommon.ops.collection_console import COLLECTION_ACTIONS
from kortravelcommon.ops.dagster_actions import DAGSTER_TARGETS, validate_dagster_action
from kortravelcommon.ops.dagster_bridge import DagsterUnavailable
from kortravelcommon.ops.events import emit_event
from kortravelcommon.ops.failure_actions import FAILURE_TARGETS, validate_failure_alias
from kortravelcommon.ops.models import (
    OpsActionOutcome,
    OpsActionRequest,
    OpsActionTarget,
    OpsAllowedAction,
    OpsEnvelope,
)
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from kortravelweather.ops_telemetry import LEDGER

from .ops_access import ACTION_SPECS
from .ops_dagster import LOCATION
from .ops_graphql import ACTIVE, REPOSITORY_TAG, SELECTOR, TERMINAL, OpsDagster
from .ops_live import OpsAccess, OpsHttpError, ops_problem
from .response import request_id

if TYPE_CHECKING:
    from .ops_collections import WeatherCollections

_LAUNCH = {"job.launch", "run.reexecute"}
_SOURCE_TAG = "kortravel/operator-source-run"
_LEGACY_SOURCE_TAG = "kortravel/admin-retry-of"


class WeatherActionRequest(OpsActionRequest):
    reason: str | None = Field(default=None, max_length=500)
    confirm_text: str | None = Field(default=None, max_length=64)


class RecoveryConfirmation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str | None = Field(default=None, max_length=500)
    confirm_text: str | None = Field(default=None, max_length=64)


@dataclass(frozen=True)
class Decision(ActionDecision):
    @property
    def status(self) -> int:
        return result_http_status(self.result, asynchronous=self.asynchronous)


def tags(run: dict[str, Any]) -> dict[str, str]:
    return {str(tag["key"]): str(tag["value"]) for tag in run.get("tags") or []}


def replay_block(run: dict[str, Any]) -> str | None:
    if run.get("status") != "FAILURE":
        return "RUN_NOT_FAILED"
    if run.get("hasReExecutePermission") is not True:
        return "DAGSTER_PERMISSION_DENIED"
    keys = tags(run)
    if "kortravel/address-request" in keys:
        return "APP_STATE_RUN"
    if not supports_full_reexecution(run, keys):
        return "PARTIAL_SELECTION"
    return None


def cancel_block(run: dict[str, Any], *, force: bool) -> str | None:
    if force and run.get("status") != "CANCELING":
        return "RUN_NOT_CANCELING"
    if run.get("status") not in UNFINISHED_RUN_STATUSES or (
        not force and run.get("status") == "CANCELING"
    ):
        return "RUN_NOT_ACTIVE"
    if run.get("hasTerminatePermission") is not True or (
        not force and run.get("canTerminate") is not True
    ):
        return "DAGSTER_PERMISSION_DENIED"
    return None


def run_allowed(access: ActionAccess, run: dict[str, Any]) -> list[OpsAllowedAction]:
    # 앱 상태·Dagster 권한·강제 종료 문구는 Weather 실행기와 같은 조건을 사용한다.
    force = access.allowed("run.force_terminate", cancel_block(run, force=True))
    for item in force:
        item.confirm_phrase = force_terminate_phrase(run["runId"])
    return [
        *access.allowed("run.cancel", cancel_block(run, force=False)),
        *force,
        *access.allowed("run.reexecute", replay_block(run)),
    ]


def instigation(row: dict[str, Any], kind: str) -> tuple[str | None, dict[str, Any]]:
    state = row.get(f"{kind}State") or {}
    status = state.get("status")
    if status not in {"RUNNING", "STOPPED"}:
        status = row.get("defaultStatus")
    return status if status in {"RUNNING", "STOPPED"} else None, state


def instigation_block(row: dict[str, Any], kind: str, start: bool) -> str | None:
    current, state = instigation(row, kind)
    if current == ("RUNNING" if start else "STOPPED"):
        return "ALREADY_RUNNING" if start else "ALREADY_STOPPED"
    if state.get("hasStartPermission" if start else "hasStopPermission") is not True:
        return "DAGSTER_PERMISSION_DENIED"
    return None


def reject(code: str, action_id: str | None, status: int = 422) -> OpsHttpError:
    return OpsHttpError(status, code, "Action rejected", result="rejected", action_id=action_id)


def validate(
    body: OpsActionRequest, action_id: str, collections: WeatherCollections | None = None
) -> None:
    spec = ACTION_SPECS.get(body.action)
    target = body.target.id
    if spec is None or spec[0] != body.target.kind or not (1 <= len(target) <= 256):
        raise reject("INVALID_ACTION_TARGET", action_id)
    if any(char.isspace() or not char.isprintable() for char in target):
        raise reject("INVALID_ACTION_TARGET", action_id)
    if spec[0] == "job" and ":" in target.removeprefix(f"{LOCATION}:"):
        raise reject("INVALID_ACTION_TARGET", action_id)
    error = None
    if body.action in DAGSTER_TARGETS:
        error = validate_dagster_action(body)
        if error in {"BAD_TARGET", "UNKNOWN_ACTION"}:
            raise reject("INVALID_ACTION_TARGET", action_id)
    elif body.action in COLLECTION_ACTIONS:
        error = "INVALID_ACTION_TARGET" if collections is None else collections.validate(body)
        if error in {"INVALID_ACTION_TARGET", "PARAM_INVALID_CRON"}:
            raise reject(error, action_id)
    elif body.action in FAILURE_TARGETS:
        error = validate_failure_alias(body, expected_kind="signature")
    elif body.params:
        error = "BAD_PARAMS"
    code = check_confirmation(
        spec[1],
        reason=body.reason,
        confirm_text=body.confirm_text,
        confirm_phrase=force_terminate_phrase(target),
        dry_run=body.dry_run,
    )
    if code:
        raise reject(code, action_id)
    if error:
        raise reject("INVALID_ACTION_PARAMETERS", action_id)


async def _change_failure(
    conn: AsyncConnection,
    record: ActionRecord,
) -> Decision:
    table = LEDGER.q("ops_failure_signature")
    signature = record.target_id
    row = (
        (
            await conn.execute(
                text(
                    f"SELECT state, ack_at, mute_until FROM {table} WHERE signature=:id FOR UPDATE"
                ),
                {"id": signature},
            )
        )
        .mappings()
        .one_or_none()
    )
    if row is None or row["state"] == "resolved":
        return Decision("blocked", "SIGNATURE_NOT_FOUND" if row is None else "SIGNATURE_RESOLVED")
    values: dict[str, Any] = {"id": signature}
    if record.action == "failure.ack":
        if row["state"] == "acked":
            return Decision("unchanged")
        assignment = "state='acked', ack_by=:actor, ack_at=:at, ack_memo=:memo"
        values |= {
            "actor": record.actor,
            "at": record.created_at,
            "memo": record.params.get("memo"),
        }
    elif record.action == "failure.mute":
        until = record.created_at + timedelta(hours=record.params.get("hours", 24))
        if until <= datetime.now(UTC):
            return Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
        if row["mute_until"] is not None and row["mute_until"] >= until:
            return Decision("unchanged")
        assignment = "mute_until=:until"
        values["until"] = until
    else:
        if row["mute_until"] is None:
            return Decision("unchanged")
        assignment = "mute_until=NULL"
    saved = (
        (
            await conn.execute(
                text(
                    f"UPDATE {table} SET {assignment} WHERE signature=:id "
                    "RETURNING state,mute_until"
                ),
                values,
            )
        )
        .mappings()
        .one()
    )
    await emit_event(
        conn,
        LEDGER.schema,
        topic="failure.signature",
        key=signature,
        kind=record.action,
        data={"signature": signature, "state": "muted" if saved["mute_until"] else saved["state"]},
        dedupe_key=f"weather:failure-action:{record.action_id}",
    )
    return Decision("accepted", effect={"signature": signature})


class WeatherActions:
    def __init__(self, engine: AsyncEngine, dagster: OpsDagster, fingerprint_key: bytes) -> None:
        self.engine = engine
        self.dagster = dagster
        self.store = ActionStore(engine, LEDGER, fingerprint_key=fingerprint_key)
        #: 수집 주기 저장. 감사 기록(``store``)을 함께 쓰므로 REST를 조립할 때 채운다.
        self.collections: WeatherCollections | None = None

    async def _reservation(self, record: ActionRecord) -> tuple[dict[str, Any] | None, bool]:
        candidates = [("kortravel/action_id", record.action_id)]
        if record.action == "run.reexecute":
            candidates += [(key, record.target_id) for key in (_SOURCE_TAG, _LEGACY_SOURCE_TAG)]
        for key, value in candidates:
            rows, _ = await self.dagster.runs(
                filters={"tags": [{"key": key, "value": value}]}, limit=10
            )
            for row in rows:
                observed = tags(row)
                if observed.get(key) == value:
                    return row, observed.get("kortravel/action_id") == record.action_id
        return None, False

    async def _observed_failure(self, record: ActionRecord) -> Decision:
        # Retry never overwrites a later operator mutation. The domain event is committed
        # with the signature update and proves that the original action took effect.
        async with self.engine.connect() as conn:
            applied = await conn.scalar(
                text("""
                SELECT 1 FROM ops_console.ops_event WHERE dedupe_key=:key
            """),
                {"key": f"weather:failure-action:{record.action_id}"},
            )
        if applied:
            return Decision("accepted", effect={"signature": record.target_id})
        return Decision("blocked", "RECOVERY_NEEDS_OPERATOR")

    async def observed(self, record: ActionRecord) -> Decision | None:
        if record.action in _LAUNCH:
            row, ours = await self._reservation(record)
            if row and row["status"] != "NOT_STARTED":
                return self._launched(row, ours)
        elif record.action.startswith("failure."):
            decision = await self._observed_failure(record)
            if decision.result == "accepted":
                return decision
        elif record.action in COLLECTION_ACTIONS:
            assert self.collections is not None
            seen = await self.collections.console.observe(record)
            if seen is not None and seen.result == "accepted":
                return Decision(seen.result, effect=seen.effect)
        elif record.action.startswith("run."):
            decision = await self._run_control(record, recover=True)
            if decision.result == "accepted":
                return decision
        elif record.action.startswith(("schedule.", "sensor.")):
            decision = await self._instigation(record, recover=True)
            if decision.result == "accepted":
                return decision
        return None

    @staticmethod
    def _launched(row: dict[str, Any], ours: bool) -> Decision:
        return Decision(
            "accepted" if ours else "unchanged", effect={"run_id": row["runId"]}, asynchronous=ours
        )

    async def _launch(self, record: ActionRecord) -> Decision:
        if known := await self.observed(record):
            return known
        job = record.target_id.removeprefix(f"{LOCATION}:")
        config: dict[str, Any] = {}
        original = None
        if record.action == "run.reexecute":
            original = await self.dagster.run(record.target_id)
            if original is None:
                return Decision("blocked", "RUN_NOT_FOUND")
            if code := replay_block(original):
                return Decision("blocked", code)
            old = await self.dagster.run(record.target_id, config=True)
            if not old or old["status"] != "FAILURE" or not isinstance(old.get("runConfig"), dict):
                return Decision("blocked", "REPLAY_CONFIG_UNAVAILABLE")
            job = original["jobName"]
            config = old["runConfig"]
        _, repo = await self.dagster.catalog()
        if repo is None or not any(
            row["name"] == job
            and not job.startswith("__")
            and row.get("isJob") is True
            and row.get("hasLaunchExecutionPermission") is True
            for row in repo.get("pipelines", [])
        ):
            return Decision("blocked", "JOB_NOT_LAUNCHABLE")
        async with self.engine.begin() as conn:
            # Serialize new-console submissions for the same job without locking business data.
            locked = await conn.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"weather.ops.launch:{job}"},
            )
            if not locked:
                return Decision("blocked", "JOB_ALREADY_ACTIVE")
            return await self._submit_launch(record, job, config, original)

    async def _submit_launch(
        self,
        record: ActionRecord,
        job: str,
        config: dict[str, Any],
        original: dict[str, Any] | None,
    ) -> Decision:
        prior, ours = await self._reservation(record)
        if prior and prior["status"] != "NOT_STARTED":
            return self._launched(prior, ours)
        # A reservation created by the old console belongs to its original submission key.
        if prior and not ours:
            return Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
        active, _ = await self.dagster.runs(
            filters={"pipelineName": job, "statuses": list(ACTIVE)},
            limit=10,
        )
        prior_id = prior.get("runId") if prior else None
        if any(row["runId"] != prior_id for row in active):
            return Decision("unknown" if prior else "blocked", "JOB_ALREADY_ACTIVE")
        selector = {**SELECTOR, "pipelineName": job}
        key = dagster_submission_key(LOCATION, record.actor, record.action_id)
        intent = run_tags(
            action_id=record.action_id, actor=record.actor, request_id=record.request_id
        )
        intent |= {
            REPOSITORY_TAG["key"]: REPOSITORY_TAG["value"],
            "dagster/code_location": LOCATION,
        }
        if original is not None:
            selected = original.get("stepKeysToExecute")
            if isinstance(selected, list):
                data = await self.dagster.execute(
                    "KtOpsWeatherFullPlan",
                    {
                        "selector": selector,
                        "config": config,
                    },
                )
                plan = data.get("executionPlanOrError") or {}
                if plan.get("__typename") != "ExecutionPlan" or set(selected) != {
                    item["key"] for item in plan.get("steps", [])
                }:
                    return Decision("blocked", "PARTIAL_SELECTION")
            key = str(uuid5(NAMESPACE_URL, "kortravel:dagster:reexecute:" + record.target_id))
            intent[_SOURCE_TAG] = record.target_id
        data = await self.dagster.execute(
            "KtOpsWeatherLaunch",
            {
                "requestId": key,
                "params": {
                    "selector": selector,
                    "runConfigData": config,
                    "executionMetadata": {
                        "tags": [{"key": k, "value": v} for k, v in intent.items()],
                    },
                },
            },
        )
        result = data.get("result") or {}
        if result.get("__typename") != "IdempotentLaunchRunSuccess":
            if not prior and result.get("__typename") in {
                "RunConfigValidationInvalid",
                "UnauthorizedError",
                "PipelineNotFoundError",
                "InvalidSubsetError",
                "ConflictingExecutionParamsError",
            }:
                return Decision("blocked", "DAGSTER_LAUNCH_DENIED")
            return Decision("unknown", "DAGSTER_LAUNCH_UNCONFIRMED")
        run_id = (result.get("run") or {}).get("runId")
        owned = await self.dagster.run(run_id) if isinstance(run_id, str) else None
        if not owned or owned["status"] == "NOT_STARTED":
            return Decision("unknown", "DAGSTER_LAUNCH_UNCONFIRMED")
        saved_tags = tags(owned)
        ours = saved_tags.get("kortravel/action_id") == record.action_id
        same_source = original is not None and saved_tags.get(_SOURCE_TAG) == record.target_id
        if owned.get("jobName") != job or not (ours or same_source):
            return Decision("unknown", "DAGSTER_LAUNCH_UNCONFIRMED")
        return self._launched(owned, ours)

    async def _run_control(self, record: ActionRecord, *, recover: bool) -> Decision:
        run_id = record.target_id
        row = await self.dagster.run(run_id)
        if row is None:
            return Decision("blocked", "RECOVERY_NEEDS_OPERATOR" if recover else "RUN_NOT_FOUND")
        force = record.action == "run.force_terminate"
        reached = row["status"] == "CANCELED" or (not force and row["status"] == "CANCELING")
        effect = {"run_id": run_id}
        if recover:
            return (
                Decision("accepted", effect=effect)
                if reached
                else Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
            )
        if reached or (not force and row["status"] in TERMINAL):
            return Decision("unchanged", effect=effect)
        if code := cancel_block(row, force=force):
            return Decision("blocked", code)
        data = await self.dagster.execute(
            "KtOpsWeatherTerminate",
            {
                "id": run_id,
                "policy": "MARK_AS_CANCELED_IMMEDIATELY" if force else "SAFE_TERMINATE",
            },
        )
        result = data.get("result") or {}
        kind = result.get("__typename")
        if kind == "TerminateRunSuccess" and (result.get("run") or {}).get("runId") == run_id:
            return Decision("accepted", effect=effect, asynchronous=True)
        if kind in {"TerminateRunFailure", "RunNotFoundError", "UnauthorizedError"}:
            return Decision("blocked", "DAGSTER_TERMINATE_DENIED")
        return Decision("unknown", "DAGSTER_TERMINATE_UNCONFIRMED")

    async def _instigation(self, record: ActionRecord, *, recover: bool) -> Decision:
        kind, verb = record.action.split(".")
        name = record.target_id
        _, repo = await self.dagster.catalog()
        if repo is None:
            raise DagsterUnavailable("DAGSTER_CATALOG_UNAVAILABLE")
        row = next((item for item in repo.get(kind + "s", []) if item["name"] == name), None)
        if row is None:
            return Decision(
                "blocked", "RECOVERY_NEEDS_OPERATOR" if recover else "INSTIGATION_NOT_FOUND"
            )
        start = verb == "start"
        current, state = instigation(row, kind)
        wanted = "RUNNING" if start else "STOPPED"
        effect = {"status": wanted}
        if recover:
            return (
                Decision("accepted", effect=effect)
                if current == wanted
                else Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
            )
        if current == wanted:
            return Decision("unchanged", effect=effect)
        if code := instigation_block(row, kind, start):
            return Decision("blocked", code)
        if not start and not state.get("id"):
            return Decision("blocked", "INSTIGATION_ID_UNAVAILABLE")
        operation = f"KtOpsWeather{verb.title()}{kind.title()}"
        values = {"selector": {**SELECTOR, f"{kind}Name": name}} if start else {"id": state["id"]}
        data = await self.dagster.execute(operation, values)
        result = (data.get("result") or {}).get("__typename")
        expected = (
            "ScheduleStateResult"
            if kind == "schedule"
            else "Sensor"
            if start
            else "StopSensorMutationResult"
        )
        if result == expected:
            return Decision("accepted", effect=effect)
        if result in {"UnauthorizedError", "ScheduleNotFoundError", "SensorNotFoundError"}:
            return Decision("blocked", "DAGSTER_INSTIGATION_DENIED")
        return Decision("unknown", "DAGSTER_INSTIGATION_UNCONFIRMED")

    async def decide(self, record: ActionRecord, *, recover: bool) -> Decision:
        try:
            async with asyncio.timeout(45):
                if record.action.startswith("failure."):
                    if recover:
                        return await self._observed_failure(record)
                    async with self.engine.begin() as conn:
                        return await _change_failure(conn, record)
                if record.action in COLLECTION_ACTIONS:
                    assert self.collections is not None
                    try:
                        saved = await self.collections.decide(record, recover=recover)
                    except SQLAlchemyError:
                        # commit 뒤에 끊겼을 수 있다. 결과 확인이 저장된 번호를 다시 본다.
                        return Decision("unknown", "ACTION_FAILED")
                    return Decision(
                        saved.result, saved.code, saved.effect, asynchronous=saved.asynchronous
                    )
                if record.action in _LAUNCH:
                    result = await self._launch(record)
                    if recover and result.result == "blocked":
                        return Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
                    return result
                if record.action.startswith("run."):
                    return await self._run_control(record, recover=recover)
                return await self._instigation(record, recover=recover)
        except (DagsterUnavailable, TimeoutError):
            return Decision("unknown", "DAGSTER_UNAVAILABLE")


def _respond(
    request: Request,
    record: ActionRecord,
    decision: Decision | None = None,
    *,
    replay: bool = False,
    state_only: bool = False,
) -> JSONResponse:
    headers = {"Cache-Control": "no-store", "X-Request-ID": request_id(request)}
    if replay:
        headers.update(REPLAY_HEADERS)
    if decision is None:
        if record.result is None or record.http_status is None:
            raise _in_progress(record.action_id)
        result, effect, code, status = (
            record.result,
            shown_effect(record),
            record.reason_code,
            record.http_status,
        )
    else:
        result, effect, code, status = (
            decision.result,
            decision.effect,
            decision.code,
            decision.status,
        )
    if result == "blocked" and not state_only:
        response = ops_problem(
            request,
            OpsHttpError(
                409,
                code or "ACTION_BLOCKED",
                "Action blocked",
                result=result,
                action_id=record.action_id,
            ),
        )
        response.headers.update(headers)
        return response
    body = OpsActionOutcome.model_validate(
        {
            "action_id": record.action_id,
            "action": record.action,
            "target": OpsActionTarget(kind=record.target_kind, id=record.target_id),
            "result": result,
            "effect": effect,
            "reason_code": code,
        }
    )
    return JSONResponse(
        {
            "data": body.model_dump(mode="json"),
            "meta": {"request_id": request_id(request), "duration_ms": 0},
        },
        status_code=200 if state_only else status,
        headers=headers,
    )


def _in_progress(action_id: str) -> OpsHttpError:
    return OpsHttpError(409, "IDEMPOTENCY_IN_PROGRESS", "Action in progress", action_id=action_id)


async def _complete(
    service: WeatherActions,
    request: Request,
    before: ActionRecord,
    token: str,
    *,
    recover: bool,
) -> JSONResponse:
    decision = await service.decide(before, recover=recover)
    needs_operator = recover and decision.code == "RECOVERY_NEEDS_OPERATOR"
    record = await service.store.complete(
        actor=before.actor,
        action_id=before.action_id,
        token=token,
        result="unknown" if needs_operator else decision.result,
        http_status=202 if needs_operator else decision.status,
        effect=decision.effect,
        reason_code=decision.code,
    )
    if record is None:
        raise _in_progress(before.action_id)
    return _respond(request, record, decision if needs_operator else None)


def _key(value: str | None) -> str:
    try:
        return parse_idempotency_key(value)
    except ValueError as exc:
        raise reject("IDEMPOTENCY_KEY_INVALID", None) from exc


def _authorized(access: ActionAccess, row: ActionRecord | None) -> ActionRecord:
    if row is None or not access.can_read(row):
        raise OpsHttpError(404, "ACTION_NOT_FOUND", "Action not found")
    if ACTION_SPECS.get(row.action) != (row.target_kind, row.tier) or row.dry_run:
        raise reject("ACTION_POLICY_CHANGED", row.action_id, 403)
    return row


def install_actions(router: APIRouter, service: WeatherActions) -> None:
    @router.post(
        "/actions",
        response_model=OpsEnvelope[OpsActionOutcome],
        responses={202: {"model": OpsEnvelope[OpsActionOutcome]}},
    )
    async def post_action(
        request: Request,
        body: WeatherActionRequest,
        access: OpsAccess,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> JSONResponse:
        if not access.actions:
            raise reject("FORBIDDEN", None, 403)
        key = _key(idempotency_key)
        if body.action in ACTION_SPECS and not access.permits(body.action):
            raise reject("FORBIDDEN", key, 403)
        validate(body, key, service.collections)
        begun = await service.store.begin(
            actor=access.actor,
            actor_name=access.actor_name,
            action_id=key,
            body=body.model_dump(mode="json"),
            tier=ACTION_SPECS[body.action][1],
            request_id=request_id(request),
        )
        if begun.kind == "replay" and begun.record is not None:
            return _respond(request, _authorized(access, begun.record), replay=True)
        if begun.kind == "mismatch":
            raise OpsHttpError(
                409, "IDEMPOTENCY_KEY_MISMATCH", "Idempotency key mismatch", action_id=key
            )
        if begun.kind != "new" or begun.token is None:
            raise _in_progress(key)
        row = await get_record(access, key)
        return await _complete(service, request, row, begun.token, recover=False)

    async def get_record(access: ActionAccess, action_id: str) -> ActionRecord:
        if not access.actions:
            raise reject("FORBIDDEN", None, 403)
        key = _key(action_id)
        row = await service.store.get(access.actor, key, allowed_actions=access.actions)
        return _authorized(access, row)

    @router.get("/actions/{action_id}", response_model=OpsEnvelope[OpsActionOutcome])
    async def get_action(request: Request, action_id: str, access: OpsAccess) -> JSONResponse:
        row = await get_record(access, action_id)
        observed = None
        if row.result == "unknown":
            try:
                async with asyncio.timeout(5):
                    observed = await service.observed(row)
            except (DagsterUnavailable, TimeoutError):
                pass
        if observed is not None and observed.result in {"accepted", "unchanged", "blocked"}:
            resolved = await service.store.resolve_unknown(
                access.actor,
                row.action_id,
                result=observed.result,
                http_status=observed.status,
                effect=observed.effect,
                reason_code=observed.code,
                request_id=request_id(request),
            )
            row = _authorized(access, resolved) if resolved else await get_record(access, action_id)
        return _respond(request, row, state_only=True)

    @router.post(
        "/actions/{action_id}/recover",
        response_model=OpsEnvelope[OpsActionOutcome],
        responses={202: {"model": OpsEnvelope[OpsActionOutcome]}},
    )
    async def recover_action(
        request: Request,
        action_id: str,
        access: OpsAccess,
        confirmation: RecoveryConfirmation | None = None,
    ) -> JSONResponse:
        row = await get_record(access, action_id)
        if row.result != "unknown":
            return _respond(request, row)
        key = row.action_id
        supplied = confirmation or RecoveryConfirmation()
        code = check_confirmation(
            row.tier,
            reason=supplied.reason,
            confirm_text=supplied.confirm_text,
            confirm_phrase=force_terminate_phrase(row.target_id),
        )
        if code:
            raise reject(code, key)
        token = await service.store.reopen_for_recover(
            access.actor, key, request_id=request_id(request)
        )
        if token is None:
            raise _in_progress(key)
        return await _complete(service, request, row, token, recover=True)
