"""이관 소유자가 아닌 역할로 지역 특보 상태를 다시 만들고 조회한다."""

from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker
from test_alert_event_store import publish, raw_row, source
from test_alert_event_store import repo as repo

from kortravelweather.alert_projection import read_alerts
from kortravelweather.alert_state_store import rebuild_alert_states
from kortravelweather.models import kst_now


def test_separate_alert_read_and_rebuild_roles(repo):
    publish(repo, [source([raw_row()])])
    reader = "reader_" + uuid4().hex
    writer = "writer_" + uuid4().hex
    derived = "weather_alert_states, weather_location_alert_areas"
    with repo.engine.connect() as conn:
        # 역할·권한까지 한 번에 되돌린다. 등록된 서비스 계정을 변경하지 않는다.
        transaction = conn.begin()
        try:
            for role in (reader, writer):
                conn.exec_driver_sql(f"CREATE ROLE {role} NOLOGIN")
                conn.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {role}")
                conn.exec_driver_sql(
                    f"GRANT SELECT ON {derived}, weather_alert_events, weather_sync_runs TO {role}"
                )
            conn.exec_driver_sql(
                f"GRANT SELECT ON reverse_address_entries, weather_locations TO {writer}"
            )
            conn.exec_driver_sql(f"GRANT INSERT, UPDATE, DELETE ON {derived} TO {writer}")
            conn.exec_driver_sql(
                f"GRANT SELECT, INSERT, UPDATE ON weather_alert_area_pending TO {writer}"
            )
            conn.exec_driver_sql(f"SET LOCAL ROLE {writer}")
            with Session(bind=conn) as session, session.begin():
                assert rebuild_alert_states(session) == 1
            conn.exec_driver_sql(f"SET LOCAL ROLE {reader}")
            for table in derived.split(", "):
                for permission in ("INSERT", "UPDATE", "DELETE"):
                    assert not conn.scalar(
                        text("SELECT has_table_privilege(current_user, :table, :permission)"),
                        {"table": table, "permission": permission},
                    )
            result = read_alerts(
                SimpleNamespace(_session_factory=sessionmaker(bind=conn)),
                ["unmapped"], include_partial=True, now=kst_now(),
            )
            assert result and result["unmapped"].context.mapping_status == "unknown"
        finally:
            transaction.rollback()
