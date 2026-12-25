"""사전 계산 summary만 조회한다. fact와 비공개 winner JSON은 읽지 않는다."""

import json
from collections import defaultdict
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import and_, func, or_, select, text, tuple_

from .export_cancellation import checkpoint
from .export_capacity import any_of
from .export_conditional import content_etag
from .export_daily import KST, SLOTS, summarize
from .export_daily_store import daily_coverage_table, daily_summary_tables
from .export_heads import _digest
from .export_inventory_selection import (
    MAX_SELECTED_ROWS,
    SDK_NETWORKS,
    catalog_source_projection,
    counts_for_freshness,
    freshness_min,
    source_max_age,
)
from .export_snapshots import (
    MAX_PAGE_BYTES,
    MAX_SNAPSHOT_LOCATIONS,
    PAGE_META_RESERVE,
    ExportCursorInvalid,
    ExportSnapshotExpired,
    ExportSnapshotUnavailable,
    FrozenCurrentExports,
    snapshot_expires_at,
)
from .read_performance import measured_stage

# 한 번에 최대 8위치×31일×3구간 scalar만 읽는다. 원본 hourly_winners는 고르지 않는다.
_SUMMARY_LOCATION_BATCH = 8


class DailySummaryExports(FrozenCurrentExports):
    def __init__(self, *args, days=14, location_id=None, providers=("python-kma-api",), **kwargs):
        super().__init__(*args, providers=providers, **kwargs)
        if not 1 <= days <= 31:
            raise ExportCursorInvalid("요약 기간은 1~31일입니다.")
        self.table, self.progress = daily_summary_tables(self.heads.metadata)
        self.coverage = daily_coverage_table(self.heads.metadata)
        self.providers = tuple(sorted(set(providers)))
        self.days, self.location_id = days, location_id
        self.selection = {
            "kind": "daily-summaries",
            "days": days,
            "location_id": location_id,
            "providers": list(self.providers),
        }
        if self.source_inventory:
            self.selection.update({
                "source_inventory": 1,
                "expected_sources": [list(source) for source in sorted(self.expected_sources)],
                "optional_sources": [list(source) for source in sorted(self.optional_sources)],
            })
        self.resource = "daily-summaries:" + _digest(self.selection)

    def _coverage_rows(self, connection, keys):
        catalog = self.heads.metadata.tables["weather_locations"]
        coverage = self.coverage
        rows = list(
            connection.execute(
                select(coverage)
                .join(catalog, catalog.c.location_id == coverage.c.location_id)
                .where(
                    coverage.c.location_id.in_(keys)
                    if self.location_id or not self.source_inventory else True,
                    coverage.c.provider.in_(self.providers),
                    catalog.c.enabled.is_(True),
                    or_(
                        and_(
                            coverage.c.provider == "python-kma-api",
                            coverage.c.nx == catalog.c.nx,
                            coverage.c.ny == catalog.c.ny,
                        ),
                        and_(
                            coverage.c.provider != "python-kma-api",
                            coverage.c.latitude == catalog.c.latitude,
                            coverage.c.longitude == catalog.c.longitude,
                        ),
                    ),
                )
                .order_by(coverage.c.location_id, coverage.c.namespace)
                .limit(MAX_SELECTED_ROWS + 1)
            ).mappings()
        )
        if len(rows) > MAX_SELECTED_ROWS:
            raise ExportSnapshotUnavailable("관측 coverage metadata 상한을 넘었습니다.")
        return rows

    def _selected_coverage(self, connection, keys):
        # API 첫 페이지의 freeze와 값 조회가 같은 RR을 사용한다. 같은 roster의 건강도를
        # 한 요청 안에서 두 번 계산하지 않는다. 다른 TX·요청·cursor에는 넘기지 않는다.
        memo = getattr(self, "_daily_coverage_memo", None)
        if memo is not None and memo[0] is connection and memo[1] == tuple(keys):
            return memo[2]
        rows = self._coverage_rows(connection, keys)
        if self.source_inventory:
            rows, unconfirmed = self._inventory_coverage(connection, keys, rows)
        else:
            unconfirmed = False
        if not self.source_inventory and {r["location_id"] for r in rows} != set(keys):
            raise ExportSnapshotUnavailable("선택 위치의 승인 관측 coverage가 준비되지 않았습니다.")
        owners, attempts = self.heads.lifecycle.owners, self.heads.lifecycle.attempts
        runs = self.heads.metadata.tables["weather_sync_runs"]
        scopes = {r["source_scope"] for r in rows}
        statuses = list(
            connection.execute(
                select(attempts.c.status, runs.c.status, self.heads.generations.c.generation_id)
                .select_from(
                    owners.join(attempts, owners.c.active_attempt_id == attempts.c.attempt_id)
                    .join(runs, runs.c.run_id == attempts.c.run_id)
                    .outerjoin(
                        self.heads.generations,
                        self.heads.generations.c.attempt_id == attempts.c.attempt_id,
                    )
                )
                .where(any_of(owners.c.source_scope, sorted(scopes))
                       if connection.dialect.name == "postgresql" else
                       owners.c.source_scope.in_(scopes))
            )
        )
        self.daily_health_digest = _digest(sorted([list(row) for row in statuses], key=str))
        unconfirmed |= len(statuses) != len(scopes) or any(
            attempt == "failed"
            or run not in {"running", "success"}
            or (run == "success" and generation is None)
            for attempt, run, generation in statuses
        )
        result = rows, unconfirmed
        if self.selection_cache is not None and connection is getattr(
            self, "_daily_connection", None,
        ):
            self._daily_coverage_memo = connection, tuple(keys), result
        return result

    def _daily_health(self, connection, frozen, keys, *, reuse):
        """페이지 meta의 현재 건강도: ``(coverage를 읽었나, 수집 시각, 미확인)``.

        ``daily_health_digest``도 정한다. 전체 roster의 coverage·승인 선택·scope 상태(운영 2,430
        scope)를 페이지마다 다시 읽던 것을, current와 같은 상태 판정 공유로 바꾼다
        (``FrozenCurrentExports._current_state_stale``): 판정은 snapshot·reader 설정마다 승인 수명
        (최대 60초) 안에서 한 번 계산하고, 이어지는 cursor 페이지는 같은 RR에서 삭제 변경
        번호(page liveness)만 읽어 같으면 다시 쓴다. 첫 페이지(``reuse=False``)는 Map의 304 판단
        기준이라 늘 새로 계산하고 결과를 남긴다. 운영(2026-11-17~12-11 odroid)에서 이 reader의
        scope 상태 4표 join이 31,687번 × 평균 907 ms(2,430행), coverage 조회가 24,333번 × 267 ms였다
        — 상세 상태 writer의 W5 순회 한 번이 2,000항목 페이지 약 50개라 같은 판정을 50번 했다.
        coverage를 못 읽은 결과(미준비)는 남기지 않는다 — 다음 페이지가 다시 본다.

        그래서 coverage가 사라져도(위치 비활성화 등) cursor 페이지는 판정 수명(최대 60초) 동안
        ``ok``를 낼 수 있다(삭제 변경 번호가 바뀌는 head·세대·plan 삭제는 다음 페이지에서 바로
        반영). 공유는 승인 선택 캐시 경로(``source_inventory``, ``selection_deadline``이 있을
        때)에서만 하고, 판정 캐시는 current와 같은 LRU라 밀려나면 다시 계산한다.
        """
        cache = self._state_proof_cache()
        token = started = None
        key = (id(self.repository.engine), self._state_signature(),
               frozen["snapshot_id"], frozen["manifest_digest"])
        if cache is not None:
            from .export_page_liveness import capture_liveness
            from .export_snapshots import STATUS_PROOF_MIN_REMAINING

            started = cache.clock()
            token = capture_liveness(connection, self.heads.metadata)
            proof = (cache.read_status(key, token, min_remaining=STATUS_PROOF_MIN_REMAINING)
                     if reuse else None)
            if proof is not None:
                (source, unconfirmed, self.daily_health_digest), deadline = proof
                self.selection_deadline = min(self.selection_deadline or deadline, deadline)
                if self.reuse_liveness is None:
                    self.reuse_liveness = token
                self.page_status_proof = "reused"
                return True, source, unconfirmed
            if self.reuse_liveness is None and token is not None:
                self.reuse_liveness = token
        try:
            coverage, unconfirmed = self._selected_coverage(connection, keys)
        except ExportSnapshotUnavailable:
            # 이전 승인 roster의 값은 유지한다. 처음 조회한 미준비 위치에는
            # snapshot 자체가 없으므로 _freeze_daily가 여전히503을 반환한다.
            self.daily_health_digest = "coverage-unavailable"
            self.page_status_proof = "computed"
            return False, None, True
        source = freshness_min(
            (r["source_collected_at"] for r in coverage), datetime.now(UTC), dataset=None,
        )
        if cache is not None and self.selection_deadline is not None:
            cache.put_status(
                key, (source, bool(unconfirmed), self.daily_health_digest),
                min(self.selection_deadline, started + 60), token,
            )
        self.page_status_proof = "computed"
        return True, source, unconfirmed

    def validate_reusable_page(self):
        from .export_page_cache import PageReuseExpired

        now = datetime.now(UTC).astimezone(KST)
        before = self.reuse_wall_started.astimezone(KST)
        if (now.date(), now.hour // 6) != (before.date(), before.hour // 6):
            raise PageReuseExpired()
        return super().validate_reusable_page()

    def _inventory_catalog(self, connection):
        # 전체 anchor는 같은 RR 안에서만 공유한다. 다른 요청/connection의 값은 잇지 않는다.
        memo = getattr(self, "_daily_catalog_memo", None)
        if memo is not None and memo[0] is connection:
            return memo[1]
        catalog = self.heads.metadata.tables["weather_locations"]
        source_from, source_columns = catalog_source_projection(catalog)
        locations = connection.execute(select(
            catalog.c.location_id, catalog.c.latitude, catalog.c.longitude,
            catalog.c.nx, catalog.c.ny, *source_columns,
        ).select_from(source_from).where(
            catalog.c.enabled.is_(True),
        ).order_by(catalog.c.location_id).limit(
            MAX_SNAPSHOT_LOCATIONS + 1,
        )).mappings().all()
        if len(locations) > MAX_SNAPSHOT_LOCATIONS:
            raise ExportSnapshotUnavailable("활성 catalog 상한을 넘었습니다.")
        if connection is getattr(self, "_daily_connection", None):
            self._daily_catalog_memo = connection, locations
        return locations

    def _inventory_coverage(self, connection, keys, rows):
        """실제 승인 관측별 reducer 진도를 확인하고 예보 전용 위치와 구분한다."""
        locations = self._inventory_catalog(connection)
        if self.location_id is None:
            # cursor roster는 고정하되 새 실제 관측 source의 미처리를 건강도로 숨기지 않는다.
            keys = [row["location_id"] for row in locations]
        keys = set(keys)
        from .export_artifacts import ExportArtifactError, ExportGuardTimeout

        try:
            selection = self._approved_selection(
                connection, locations, health_location_ids=keys if self.location_id else None,
            )
        except ExportGuardTimeout:
            raise
        except (ExportArtifactError, KeyError, TypeError, ValueError) as exc:
            raise ExportSnapshotUnavailable("관측 source 승인 집합이 준비되지 않았습니다.") from exc
        expected = {
            (scope.descriptor.namespace, key): scope
            for scope in selection.scopes for key in scope.location_ids if key in keys
        }
        approved_sources = {
            (scope.descriptor.provider, scope.descriptor.dataset_key, key)
            for scope in selection.scopes for key in scope.location_ids if key in keys
        }
        coverage = {(r["namespace"], r["location_id"]): r for r in rows}
        # SDK가 이번 HTTP에서 새 관측소를 발견하면 native catalog는 먼저 저장한다.
        # 다음 cohort 전이라도 명시된 관측망 anchor를 예보 전용/무관측0으로 오인하지 않는다.
        known_observed = {
            (provider, dataset, row["location_id"])
            for row in locations if row["location_id"] in keys
            for provider, dataset in self.expected_sources
            if row.get("point_provider") == provider and (
                    dataset == "airkorea_realtime_measurement"
                    or dataset in SDK_NETWORKS
                    and SDK_NETWORKS[dataset] == row.get("point_network")
                    and dataset != "khoa_beach_index"
            )
        }
        from .export_external_cohorts import external_cohort_table

        cohorts = external_cohort_table(self.heads.metadata)
        target = func.json_array_elements(cohorts.c.targets).column_valued(
            "daily_target", joins_implicitly=True,
        )
        target_key = target.op("->>")("location_id")
        declared = set(connection.execute(select(
            cohorts.c.provider, cohorts.c.dataset_key, target_key,
        ).select_from(cohorts).where(
            tuple_(cohorts.c.provider, cohorts.c.dataset_key).in_(self.expected_sources),
            any_of(target_key, sorted(keys)) if connection.dialect.name == "postgresql"
            else target_key.in_(keys),
        ).distinct().limit(MAX_SELECTED_ROWS + 1)))
        if len(declared) > MAX_SELECTED_ROWS:
            raise ExportSnapshotUnavailable("사전 관측 source metadata 상한을 넘었습니다.")
        # 만료한 승인은 미승인이 아니라 그 원천이 더는 내지 않는 위치다(공백, stale 아님).
        missing = (declared | known_observed) - approved_sources - selection.expired
        optional = set(self.optional_sources)
        if self.location_id is not None and any(
            (provider, dataset) not in optional for provider, dataset, _ in missing
        ):
            # 개별 위치의 필수 원천 최초 승인 전에는 다른 원천 요약을 대신 내보내지 않는다.
            raise ExportSnapshotUnavailable("선택 관측 source의 최초 승인이 없습니다.")
        # 전체 목록은 한 번도 승인되지 않은 anchor(측정 없는 측정소·응답에서 빠진 지점) 때문에
        # 영구503이 되지 않도록 stale로 낮춘다. 그 위치는 승인된 원천만 요약한다.
        if expected.keys() - coverage.keys():
            # 승인 관측이 있으나 요약이 한번도 계산되지 않은 경우를 무관측0으로 꾸미지 않는다.
            raise ExportSnapshotUnavailable("승인 관측의 사전 계산이 아직 준비되지 않았습니다.")
        selected = [coverage[key] for key in sorted(expected)]
        now = datetime.now(UTC)
        unconfirmed = selection.unconfirmed or bool(missing) or any(
            coverage[key]["generation_id"] != scope.generation_id
            or now - coverage[key]["source_collected_at"]
            > (scope.max_age or source_max_age(scope.descriptor.dataset_key))
            for key, scope in expected.items()
            if counts_for_freshness(
                scope.source_collected_at, now, dataset=scope.descriptor.dataset_key,
            )
        ) or not any(
            counts_for_freshness(
                scope.source_collected_at, now, dataset=scope.descriptor.dataset_key,
            )
            for scope in expected.values()
        )
        # 관측 dataset 대상이 아닌 위치는 null/sample_count=0을 제공할 수 있다.
        # 원천 clock을 다른 위치에서 빌리지 않고 메타는 unknown/stale로 둔다.
        return selected, unconfirmed or not expected

    @measured_stage("freeze")
    def _freeze_daily(self):
        try:
            return self._freeze_daily_ready()
        except ExportSnapshotUnavailable:
            previous = self._previous_daily()
            if previous is None:
                raise
            return previous

    def _previous_daily(self):
        now = datetime.now(UTC)
        today = now.astimezone(KST).date()
        # roster·coverage digest는 이전 완전 집합을 유지하고 날짜 창만 오늘 KST로 옮긴다.
        # 값은 페이지마다 다시 읽으므로 fallback이 길어져도 오늘 구간이 빠지지 않는다.
        window = {
            "first_date": (today - timedelta(days=self.days - 1)).isoformat(),
            "last_date": today.isoformat(),
        }
        with self.heads._transaction() as connection:
            previous = connection.execute(select(self.snapshots).where(
                self.snapshots.c.daily_resource == self.resource,
            ).order_by(self.snapshots.c.issue_order.desc()).limit(1)).mappings().one_or_none()
            if previous is None:
                return None
            if (
                previous["expires_at"] > now
                and previous["manifest"].get("fallback_unconfirmed")
                and previous["manifest"].get("last_date") == window["last_date"]
            ):
                return {**previous, "_reused": True}
            row = dict(previous)
            row.pop("issue_order", None)
            for column in self.snapshots.c:
                if column.computed is not None:
                    row.pop(column.name, None)
            row["manifest"] = {**row["manifest"], **window, "fallback_unconfirmed": True}
            row.update(snapshot_id=str(uuid4()), manifest_digest=_digest(row["manifest"]),
                       created_at=now, expires_at=snapshot_expires_at(now))
            connection.execute(self.snapshots.insert().values(**row))
            return row

    def _freeze_daily_ready(self):
        now = datetime.now(UTC)
        with self._daily_transaction() as c:
            ready = c.execute(select(self.progress)).mappings().one_or_none()
            if ready is None or ready["source_collected_at"] is None:
                raise ExportSnapshotUnavailable("승인된 관측 요약이 아직 없습니다.")
            if self.source_inventory:
                keys = [row["location_id"] for row in self._inventory_catalog(c)
                        if self.location_id is None or row["location_id"] == self.location_id]
            else:
                catalog = self.heads.metadata.tables["weather_locations"]
                query = select(catalog.c.location_id).where(catalog.c.enabled.is_(True))
                if self.location_id:
                    query = query.where(catalog.c.location_id == self.location_id)
                keys = list(c.scalars(query.order_by(catalog.c.location_id).limit(
                    MAX_SNAPSHOT_LOCATIONS + 1,
                )))
            if not keys or len(keys) > MAX_SNAPSHOT_LOCATIONS:
                raise ExportSnapshotUnavailable("선택 위치 집합이 준비되지 않았습니다.")
            coverage, _ = self._selected_coverage(c, keys)
            today = now.astimezone(KST).date()
            manifest = {
                "selection": self.selection,
                "daily_resource": self.resource,
                "locations": keys,
                "first_date": (today - timedelta(days=self.days - 1)).isoformat(),
                "last_date": today.isoformat(),
                "coverage": _digest(
                    [[r["location_id"], r["namespace"], r["generation_id"]] for r in coverage]
                ),
            }
            digest = _digest(manifest)
            existing = (
                c.execute(
                    select(self.snapshots)
                    .where(
                        self.snapshots.c.daily_resource == self.resource,
                    )
                    .order_by(self.snapshots.c.issue_order.desc())
                    .limit(1)
                )
                .mappings()
                .one_or_none()
            )
            if (
                existing is not None and existing["manifest_digest"] == digest
                and existing["expires_at"] > now
            ):
                if c is getattr(self, "_daily_connection", None):
                    self._daily_progress_memo = c, ready
                return {**existing, "_reused": True}
            row = {
                "snapshot_id": str(uuid4()),
                "manifest_digest": digest,
                "manifest": manifest,
                # 일별 요약 coverage는 관측만 담고 원천(dataset)을 싣지 않아 공통 창이다.
                "source_collected_at": freshness_min(
                    (r["source_collected_at"] for r in coverage), now, dataset=None,
                ),
                "data_revision_at": min(
                    [r["published_at"] for r in coverage
                     if counts_for_freshness(r["source_collected_at"], now, dataset=None)]
                    or [r["published_at"] for r in coverage],
                    default=ready["published_at"],
                ),
                "created_at": now,
                "expires_at": snapshot_expires_at(now),
            }
            c.execute(self.snapshots.insert().values(**row))
            if c is getattr(self, "_daily_connection", None):
                self._daily_progress_memo = c, ready
            return row

    def page(self, *, limit, cursor):
        # 파일을 읽지 않는 DB page다. 각 RR 조회가 값을 복사하므로 GC의 파일 잠금은 불필요하다.
        return self._page_guarded(limit=limit, cursor=cursor)

    @contextmanager
    def _daily_transaction(self):
        connection = getattr(self, "_daily_connection", None)
        if connection is not None:
            yield connection
            return
        with self.repository.engine.connect().execution_options(
            isolation_level="REPEATABLE READ"
        ) as connection, connection.begin():
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            yield connection

    def _page_guarded(self, *, limit, cursor):
        # snapshot roster·coverage·사전 계산 값을 같은 MVCC에서 읽는다. 페이지가 끝나면
        # connection과 memo를 지우므로 reader 인스턴스 재사용도 다음 TX를 다시 검산한다.
        with self._daily_transaction() as connection:
            self._daily_connection = connection
            self._daily_coverage_memo = None
            self._daily_progress_memo = self._daily_catalog_memo = None
            try:
                return self._daily_page(limit=limit, cursor=cursor)
            finally:
                self._daily_coverage_memo = None
                self._daily_progress_memo = self._daily_catalog_memo = None
                self._daily_connection = None

    def _daily_page(self, *, limit, cursor):
        if cursor:
            state = self._decode(cursor)
            if state["r"] != self.resource or state["l"] != limit:
                raise ExportCursorInvalid(
                    "days/location_id/limit은 cursor 도중 변경할 수 없습니다."
                )
            with self._daily_transaction() as s:
                row = self._cursor_snapshot_row(s, state["s"])
            if row is None or row["expires_at"] <= datetime.now(UTC):
                raise ExportSnapshotExpired("요약 cursor가 만료됐습니다.")
            frozen = self._renew_reused(dict(row, _reused=True))
        else:
            checkpoint("freeze")
            frozen = self._renew_reused(self._freeze_daily())
            checkpoint("freeze")
            state = {
                "v": 1,
                "s": frozen["snapshot_id"],
                "r": self.resource,
                "l": limit,
                "g": 0,
                "p": 0,
            }
        manifest, now = frozen["manifest"], datetime.now(UTC)
        self.reuse_snapshot = (frozen["snapshot_id"], frozen["manifest_digest"])
        if manifest["selection"] != self.selection:
            raise ExportCursorInvalid("요약 cursor selection이 다릅니다.")
        first, last = (
            datetime.fromisoformat(manifest["first_date"]).date(),
            datetime.fromisoformat(manifest["last_date"]).date(),
        )
        positions = [(first + timedelta(days=i), slot) for i in range(self.days) for slot in SLOTS]
        keys, output, size = manifest["locations"], [], 0
        if state["g"] > len(keys) or state["p"] > len(positions):
            raise ExportCursorInvalid("요약 cursor 위치가 올바르지 않습니다.")
        # 페이지 식별은 handle이 아니라 selection·limit·시작 위치다
        # (cursor 문자열은 snapshot_id를 담는다).
        page_key = [self.resource, limit, cursor is None, [state["g"], state["p"]]]
        # 같은 RR에서 필요한 위치만 작은 묶음으로 읽고 frozen roster/slot 순서대로 낸다.
        # 조회 수가 위치 수에 비례하지 않도록 하되 scalar 메모리는 최대 8위치로 한정한다.
        with self._daily_transaction() as s:
            batch, batch_end = {}, state["g"]
            while state["g"] < len(keys):
                if state["g"] >= batch_end:
                    remaining = max(1, limit - len(output) + state["p"])
                    count = min(
                        _SUMMARY_LOCATION_BATCH,
                        (remaining + len(positions) - 1) // len(positions),
                    )
                    selected = keys[state["g"]:state["g"] + count]
                    batch_end = state["g"] + len(selected)
                    batch = defaultdict(dict)
                    for row in s.execute(select(
                        self.table.c.location_id, self.table.c.date,
                        self.table.c.slot, self.table.c.summary,
                    ).where(
                        any_of(self.table.c.location_id, selected)
                        if s.dialect.name == "postgresql" else
                        self.table.c.location_id.in_(selected),
                        self.table.c.date >= first, self.table.c.date <= last,
                    )):
                        batch[row.location_id][row.date, row.slot] = row.summary
                key = keys[state["g"]]
                rows = batch.get(key, {})
                while state["p"] < len(positions):
                    day, slot = positions[state["p"]]
                    item = dict(
                        rows.get((day, slot)) or summarize(key, day.isoformat(), slot, {}, now=now)
                    )
                    end = datetime.combine(day, datetime.min.time(), tzinfo=KST).replace(
                        hour=SLOTS[slot][1]
                    )
                    item["partial"] = now < end.astimezone(UTC)
                    item_size = len(json.dumps(item, ensure_ascii=False).encode()) + 1
                    if item_size > MAX_PAGE_BYTES - PAGE_META_RESERVE:
                        raise ExportSnapshotUnavailable(
                            "단일 요약이 페이지 byte 상한을 넘었습니다."
                        )
                    if (
                        len(output) >= limit
                        or size + item_size > MAX_PAGE_BYTES - PAGE_META_RESERVE
                    ):
                        break
                    output.append(item)
                    size += item_size
                    state["p"] += 1
                if state["p"] < len(positions):
                    break
                state["g"], state["p"] = state["g"] + 1, 0
            progress = getattr(self, "_daily_progress_memo", None)
            ready = (progress[1] if progress is not None and progress[0] is s else
                     s.execute(select(self.progress)).mappings().one_or_none())
            covered, source, unconfirmed = self._daily_health(
                s, frozen, keys, reuse=cursor is not None,
            )
        more = state["g"] < len(keys)
        if ready is None or ready["source_collected_at"] is None:
            raise ExportSnapshotUnavailable("사전 계산 요약 checkpoint가 없습니다.")
        # roster/날짜 범위를 고정하고 각 페이지의 최신 사전계산 값을 반환한다.
        if not covered:
            source = frozen["source_collected_at"]
        status = "stale" if (
            unconfirmed or source is None or manifest.get("fallback_unconfirmed")
            or not self.source_inventory and now - source > timedelta(hours=3)
        ) else "ok"
        page = {
            "items": output,
            "meta": {
                "generated_at": now.isoformat(),
                "source_collected_at": source.isoformat() if source is not None else None,
                "source_status": status,
                "item_count": len(output),
                "snapshot_id": frozen["snapshot_id"],
                "snapshot_generated_at": frozen["created_at"].isoformat(),
                "as_of": now.isoformat(),
                "next_cursor": self._encode(state) if more else None,
                "has_more": more,
            },
        }
        # 요약 값은 같은 manifest에서도 사전 계산 갱신·시각 경계(partial)로 바뀌므로 본문을 넣는다.
        # 그래서 비교는 값을 읽은 뒤(직렬화 전)에 하고, handle이 바뀌어도 내용이 같으면 304다.
        # 정상 freeze의 manifest는 coverage(위치·namespace·generation)를 묶어 다른 페이지 위치의
        # 요약 갱신도 digest로 드러난다. fallback(이전 coverage digest 유지)이나 이 페이지에서
        # coverage를 못 읽은 경우는 digest·건강도·수집 시각·상태가 모두 고정되므로, 사전 계산
        # checkpoint(reducer 진도)를 넣어 뒤 페이지만 바뀌어도 첫 페이지 ETag가 바뀌게 한다.
        progress_token = (
            [ready["generation_id"], ready["published_at"].isoformat()]
            if manifest.get("fallback_unconfirmed") or not covered else None
        )
        return page, content_etag(
            frozen["manifest_digest"], page_key, status, page["meta"]["source_collected_at"],
            self.daily_health_digest, output, progress_token,
        )
