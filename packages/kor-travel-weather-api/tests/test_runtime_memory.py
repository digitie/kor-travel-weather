"""쉬는 동안 export 캐시를 놓아주고, 기동 객체를 전체 가비지 수집에서 뺀다."""

from __future__ import annotations

import gc
import weakref
from datetime import UTC, datetime

from fastapi.testclient import TestClient
from kortravelweather_api import runtime_memory
from kortravelweather_api.app import create_app
from kortravelweather_api.runtime_memory import ExportMemory

from kortravelweather import export_inventory_selection
from kortravelweather.export_page_cache import ExportPageCache
from kortravelweather.export_read_cache import SnapshotMetadataCache
from kortravelweather.export_selection_cache import ExportSelectionCache
from kortravelweather.settings import WeatherSettings


class _Reader:
    """완성 페이지와 함께 캐시에 남는 reader. 승인 선택 같은 큰 상태를 들고 있다."""

    selection_deadline = 60.0
    selection_checked_after = 0.0
    reuse_wall_started = datetime.now(UTC)
    page_reuse_status = "generated"
    page_waiters = None
    _current_page_seed = None

    def validate_reusable_page(self) -> None: ...

    def reusable_page_size(self) -> int:
        return 0


def test_expired_pages_are_released_without_another_export_request():
    now = [0.0]
    pages = ExportPageCache(clock=lambda: now[0])
    reader = _Reader()
    held = weakref.ref(reader)
    pages.read(("page",), reader, lambda: ({"items": []}, "etag"))
    del reader
    memory = ExportMemory((pages,), clock=lambda: now[0])

    now[0] = 59.0
    assert memory.release(idle=False) == 0
    assert held() is not None
    now[0] = 60.0
    assert memory.release(idle=False) == 1
    assert held() is None
    assert (len(pages.entries), pages.bytes) == (0, 0)


def test_expired_metadata_selection_and_status_are_released():
    now = [0.0]
    metadata = SnapshotMetadataCache(clock=lambda: now[0])
    metadata.read("snapshot", lambda: {"refs": ["x"] * 100})
    selection = ExportSelectionCache(clock=lambda: now[0])
    selection.put_status("snapshot", True, 60.0, "token")
    now[0] = 60.0

    ExportMemory((metadata, selection), clock=lambda: now[0]).release(idle=False)

    assert (len(metadata.entries), metadata.bytes) == (0, 0)
    assert not selection.status_proofs


def test_decoded_state_is_kept_between_close_exports_and_released_once_when_idle(monkeypatch):
    released = []

    def release() -> int:
        released.append(1)
        return 3

    monkeypatch.setattr(runtime_memory, "release_decoded_artifacts", release)
    now = [0.0]
    memory = ExportMemory((), clock=lambda: now[0], idle_seconds=1200)
    assert not memory.take_idle()  # export를 받은 적이 없다.

    with memory.using():
        now[0] = 5000.0
        assert not memory.take_idle()  # 오래 걸리는 export가 아직 읽고 있다.
    now[0] += 1199.0
    assert not memory.take_idle()
    now[0] += 1.0
    assert memory.take_idle()
    assert memory.release(idle=True) >= 3
    assert not memory.take_idle()
    assert released == [1]


def test_remembered_descriptors_are_released_with_their_byte_budget():
    export_inventory_selection._remember_plans({"attempt": (object(), 10)})
    assert export_inventory_selection.release_remembered_descriptors() >= 1
    assert not export_inventory_selection._parsed_plans
    assert export_inventory_selection._parsed_plans_bytes == 0


def test_app_sweeps_the_caches_its_routes_use():
    state = create_app().state
    assert set(map(id, state.export_memory.caches)) == {
        id(state.export_page_cache), id(state.export_selection_cache),
        id(state.export_snapshot_cache),
    }


class _NoDatabase:
    def create_schema(self) -> None: ...


def test_started_app_leaves_almost_nothing_for_a_full_collection(monkeypatch):
    # 앞선 시험이 이미 뺀 객체를 되돌려 기동 직전 상태에서 시작한다.
    monkeypatch.setattr(runtime_memory, "_startup_frozen", False)
    gc.unfreeze()
    app = create_app(WeatherSettings(environment="development"), _NoDatabase())
    before = len(gc.get_objects())
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        tracked = len(gc.get_objects())
    assert before > 50_000
    assert tracked < before / 10
