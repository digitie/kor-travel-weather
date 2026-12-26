"""이관 소유자가 아닌 역할로 지역 특보 상태를 다시 만들고 조회한다."""

from copy import copy
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker
from test_alert_event_store import publish, raw_row, source
from test_alert_event_store import repo as repo
from test_alerts import _alert

from kortravelweather.alert_projection import read_alerts
from kortravelweather.alert_state_store import rebuild_alert_states
from kortravelweather.models import WeatherLocation, kst_now


def test_separate_alert_read_and_rebuild_roles(repo):
    publish(repo, [source([raw_row()])])
    now = kst_now()
    repo.upsert_location(WeatherLocation(
        location_id="alert-location", name="test", latitude=37, longitude=127,
    ))
    values = []
    key = "other-alert-source"
    repo.record_source(
        source_record_key=key, provider="other", dataset_key="kma_weather_alerts",
        source_entity_type="weather_response", source_entity_id="alert-location", payload={},
    )
    for days, title in [(5, "호우주의보 발표"), (4, "호우주의보 해제")]:
        values.append(_alert(
            now=now, title=title, source_record_key=key, target_offset=-timedelta(days=days),
            valid_until=now + timedelta(days=1) if days == 5 else None,
        ).model_copy(update={"provider": "other"}))
    repo.upsert_values(values)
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
                    f"GRANT SELECT ON {derived}, weather_alert_events, weather_sync_runs, "
                    f"weather_current_values TO {role}"
                )
            conn.exec_driver_sql(
                f"GRANT SELECT ON reverse_address_entries, weather_locations TO {writer}"
            )
            conn.exec_driver_sql(f"GRANT INSERT, UPDATE, DELETE ON {derived} TO {writer}")
            conn.exec_driver_sql(
                f"GRANT SELECT, INSERT, UPDATE ON weather_alert_area_pending TO {writer}"
            )
            conn.exec_driver_sql(f"GRANT SELECT ON weather_values TO {reader}")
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
            restricted = copy(repo)
            restricted._session_factory = sessionmaker(bind=conn)
            assert restricted.other_alerts_many(
                ["alert-location"], now=now, providers=None, include_scheduled=True,
            ) == {"alert-location": []}
            result = read_alerts(
                restricted,
                ["unmapped"], include_partial=True, now=kst_now(),
            )
            assert result and result["unmapped"].context.mapping_status == "unknown"
        finally:
            transaction.rollback()
