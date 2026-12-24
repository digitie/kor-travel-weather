"""실제 PG metadata→파일→응답/CAS 전체에서 EX writer를 배제한다."""

import multiprocessing
from contextlib import contextmanager
from pathlib import Path

import pytest
from sqlalchemy import event
from test_export_external import external_repository as external_repository
from test_export_mid_reader_postgres import _collect as collect_mid
from test_frozen_service_exports import _collect as collect_current
from test_frozen_service_exports import _collect_forecast as collect_forecast

from kortravelweather.export_artifacts import ExportArtifactError, ExportArtifactStore
from kortravelweather.export_daily_reader import DailySummaryExports
from kortravelweather.export_daily_store import refresh_daily_summaries
from kortravelweather.export_forecasts import FrozenForecastExports
from kortravelweather.export_locations import FrozenLocationExports
from kortravelweather.export_mid_reader import FrozenMidForecastExports
from kortravelweather.export_snapshots import FrozenCurrentExports


def _writer_probe(root, commands, replies):
    store = ExportArtifactStore(Path(root))
    replies.put("ready")
    while commands.get() != "stop":
        try:
            with store.guard(timeout_seconds=0.05):
                pass
        except ExportArtifactError:
            replies.put(False)
        else:
            replies.put(True)


@contextmanager
def writer_probe(root):
    context = multiprocessing.get_context("spawn")
    commands, replies = context.Queue(), context.Queue()
    process = context.Process(target=_writer_probe, args=(str(root), commands, replies))
    process.start()

    def probe():
        commands.put("probe")
        return replies.get(timeout=10)

    try:
        # 새 프로세스가 모듈을 읽는 시간은 판정이 아니다. 바쁜 기계에서는 10초를 넘는다.
        assert replies.get(timeout=120) == "ready"
        yield probe
    finally:
        if process.is_alive():
            commands.put("stop")
            process.join(10)
        if process.is_alive():
            process.terminate()
            process.join(5)
        commands.close()
        replies.close()
        assert process.exitcode == 0


@pytest.fixture(autouse=True)
def audit_real_file_reads(monkeypatch):
    """이 파일은 실제 파일 IO의 guard·PG 연결 계약을 검사한다. 복호 캐시 hit(파일 IO 없음)는
    이 계약의 대상이 아니므로, 같은 테스트 안의 재읽기도 매번 실제 파일을 읽게 한다."""
    from kortravelweather import export_artifacts

    monkeypatch.setattr(export_artifacts, "_RACY_IDENTITY_NS", 10**30)


class AuditedFiles(ExportArtifactStore):
    def __init__(self, root, repo, probe):
        super().__init__(root)
        self.repo, self.probe, self.depth, self.reads = repo, probe, 0, 0

    @contextmanager
    def guard(self, **kwargs):
        assert self.depth == 0, "공개 entry와 파일 helper가 guard를 중첩했습니다."
        with super().guard(**kwargs):
            self.depth += 1
            try:
                yield
            finally:
                self.depth -= 1

    def read(self, *args, **kwargs):
        assert self.depth == 1
        assert self.repo.engine.pool.checkedout() == 0, "파일 IO 동안 PG 연결을 붙들었습니다."
        assert not self.probe(), "파일 IO 중 EX writer가 진입했습니다."
        self.reads += 1
        yield from super().read(*args, **kwargs)


@pytest.mark.usefixtures("filesystem_exports")
@pytest.mark.parametrize("kind", ["current", "forecast", "mid", "reference", "daily"])
def test_actual_public_page_holds_the_guard_only_for_file_reads_and_releases_pg_for_files(
    external_repository, tmp_path, kind,
):
    """새 계약(2026-11-07): freeze·health SQL은 guard 밖, 파일 읽기만 공유 guard 안.

    예전 계약(page 전체를 공유 guard로)은 운영에서 freeze가 50~150초 걸리는 동안 writer를 5초
    상한에서 실패시켰다. 읽을 파일은 commit된 snapshot ref·head·보존 창이 GC에서 지킨다.
    SQL 중에는 writer가 배타 guard를 얻을 수 있어야 하고, 파일 IO 중에는 PG 연결을 쥐지 않는다.
    """
    repo = external_repository
    if kind == "mid":
        collect_mid(repo, tmp_path)
    elif kind == "forecast":
        collect_forecast(repo, tmp_path)
    else:
        collect_current(repo, tmp_path)
        if kind == "daily":
            refresh_daily_summaries(repo, ExportArtifactStore(tmp_path))
    with writer_probe(tmp_path) as probe:
        files = AuditedFiles(tmp_path, repo, probe)
        options = {"signing_key": "reader-lifetime-offline"}
        reader = {
            "current": lambda: FrozenCurrentExports(repo, files, **options),
            "forecast": lambda: FrozenForecastExports(repo, files, style="ultra_short", **options),
            "mid": lambda: FrozenMidForecastExports(repo, files, **options),
            "reference": lambda: FrozenLocationExports(repo, files, **options),
            "daily": lambda: DailySummaryExports(repo, files, **options),
        }[kind]()
        observed = {"metadata": False, "after_file": False}

        def before_sql(_connection, _cursor, statement, _parameters, _context, _many):
            assert files.depth == 0, "snapshot/health SQL 동안 artifact guard를 쥐었습니다."
            if not observed["metadata"]:
                assert probe(), "metadata SQL 동안 EX writer가 들어오지 못했습니다."
                observed["metadata"] = True
            if files.reads and not observed["after_file"]:
                assert probe(), "파일 읽기 뒤 health SQL 동안 EX writer가 들어오지 못했습니다."
                observed["after_file"] = True

        event.listen(repo.engine, "before_cursor_execute", before_sql)
        try:
            args = (
                ["current"] if kind == "current" else ["locations"] if kind == "reference" else []
            )
            page, _ = reader.page(*args, limit=1, cursor=None)
            assert page["items"] and observed["metadata"]
            if kind in {"current", "forecast", "mid"}:
                assert files.reads and observed["after_file"]
            if page["meta"]["next_cursor"]:
                reader.page(*args, limit=1, cursor=page["meta"]["next_cursor"])
        finally:
            event.remove(repo.engine, "before_cursor_execute", before_sql)
        assert files.depth == 0 and probe()


@pytest.mark.usefixtures("filesystem_exports")
def test_actual_daily_reducer_reads_files_under_guard_and_cas_without_it(
    external_repository, tmp_path,
):
    """요약 reducer도 파일 읽기만 공유 guard 안이다. checkpoint 뒤 generation은 GC가 지우지 않고
    요약 CAS는 checkpoint 행 잠금이 직렬화한다(2026-11-07 계약 변경)."""
    repo = external_repository
    collect_current(repo, tmp_path)
    with writer_probe(tmp_path) as probe:
        files = AuditedFiles(tmp_path, repo, probe)
        observed = {"metadata": False, "cas": False}

        def before_sql(_connection, _cursor, statement, _parameters, _context, _many):
            assert files.depth == 0
            if not observed["metadata"]:
                assert probe()
                observed["metadata"] = True
            if statement.lstrip().upper().startswith("UPDATE WEATHER_DAILY_SUMMARY_PROGRESS"):
                assert files.reads and probe(), "checkpoint CAS가 writer를 막았습니다."
                observed["cas"] = True

        event.listen(repo.engine, "before_cursor_execute", before_sql)
        try:
            result = refresh_daily_summaries(repo, files)
        finally:
            event.remove(repo.engine, "before_cursor_execute", before_sql)
        assert result["processed"] == 2 and all(observed.values())
        assert files.depth == 0 and probe()
