"""PostgreSQL·ASGI에서 실제 외부 키 발급, 판정, 사용량과 폐기를 검증한다."""

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app
from kortravelweather_api.auth import ADMIN_TOKEN_HEADER, SERVICE_READ_TOKEN_HEADER
from kortravelweather_api.external_keys import POLICY
from kortravelweather_api.roles import ADMIN_ROLES_HEADER
from sqlalchemy import text

from kortravelweather.settings import WeatherSettings

KEYS = "/v1/admin/public-api-keys"
READ = "/v1/weather/locations"
ADMIN = {
    ADMIN_TOKEN_HEADER: "fixture-admin",
    ADMIN_ROLES_HEADER: "admin",
    "x-kor-travel-weather-actor": "issuer",
}
BODY = {"label": "fixture", "per_minute": 10, "per_day": 100}
SITE = "https://browser.example"


@pytest.fixture
def client(repository, weather_test_database_url):
    with repository.engine.begin() as conn:
        conn.exec_driver_sql(
            "TRUNCATE weather_public_api_keys, weather_public_api_keys_counters, "
            "weather_public_api_keys_usage, weather_admin_audit_events"
        )
    settings = WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        admin_token="fixture-admin",
        service_read_token="fixture-service",
        service_read_token_next="next-service",
    )
    with TestClient(create_app(settings, repository)) as http:
        yield http


def issue(client, **options):
    response = client.post(KEYS, headers=ADMIN, json=BODY | options)
    assert response.status_code == 201
    assert "no-store" in response.headers["cache-control"]
    data = response.json()["data"]
    return data["api_key"], KEYS + "/" + data["item"]["id"]


def test_server_key_lifecycle(client, repository):
    key, path = issue(client, per_minute=1)
    headers = {POLICY.header: key}
    assert client.get(READ).status_code == 401
    assert client.get(READ, params={"key": key}).status_code == 403
    result = client.get(READ, headers=headers)
    assert result.status_code == 200 and "no-store" in result.headers["cache-control"]
    limited = client.head(READ, headers=headers)
    assert limited.status_code == 429 and int(limited.headers["retry-after"]) > 0
    assert client.portal.call(client.app.state.public_keys.flush)
    rows = client.get(path + "/usage", headers=ADMIN).json()["data"]
    assert [(r["operation"], r["requests"], r["limited"]) for r in rows] == [(READ, 1, 1)]
    assert client.patch(path, headers=ADMIN, json={"per_minute": 4}).status_code == 200
    assert client.head(READ, headers=headers).status_code == 200
    assert client.patch(path, headers=ADMIN, json={"sites": [SITE]}).status_code == 422
    assert client.delete(path, headers=ADMIN).status_code == 200
    assert client.get(READ, headers=headers).status_code == 401
    assert client.patch(path, headers=ADMIN, json={"per_day": 2}).status_code == 409
    listing = client.get(KEYS, headers=ADMIN)
    assert key not in listing.text and "key_hash" not in listing.text
    assert listing.json()["data"][0]["status"] == "revoked"
    with repository.engine.connect() as conn:
        events = conn.execute(
            text("SELECT action, actor, payload FROM weather_admin_audit_events ORDER BY id")
        ).all()
        assert [row.action for row in events] == [
            "public_api_key.issue",
            "public_api_key.update",
            "public_api_key.revoke",
        ]
        assert all(row.actor == "issuer" for row in events)
        assert key not in str(events)


def test_browser_key_site_and_mixed_credentials(client):
    key, path = issue(client, sites=[SITE])
    url = READ + "?key=" + key
    assert client.get(url).status_code == 403
    assert client.get(url, headers={"Origin": SITE + ".evil"}).status_code == 403
    assert client.get(url, headers={"Origin": SITE}).status_code == 200
    assert client.head(url, headers={"Referer": SITE + "/map"}).status_code == 200
    assert client.get(url + "&key=", headers={"Origin": SITE}).status_code == 401
    assert client.get(url, headers={"Origin": SITE, POLICY.header: key}).status_code == 401
    assert client.get(url, headers={"Origin": SITE, **ADMIN}).status_code == 401
    assert (
        client.get(url, headers={"Origin": SITE, SERVICE_READ_TOKEN_HEADER: "bad"}).status_code
        == 401
    )
    assert client.get(READ + "/?key=" + key, follow_redirects=False).status_code == 403
    assert client.patch(path, headers=ADMIN, json={"sites": ["https://new.example"]}).is_success
    assert client.get(url, headers={"Origin": SITE}).status_code == 403


def test_internal_auth_and_routes(client):
    key, _ = issue(client)
    for token in ("fixture-service", "next-service"):
        assert client.get(READ, headers={SERVICE_READ_TOKEN_HEADER: token}).is_success
    assert client.get(READ, headers=ADMIN | {ADMIN_ROLES_HEADER: "viewer"}).is_success
    assert client.get(READ, headers={ADMIN_ROLES_HEADER: "admin"}).status_code == 401
    assert client.get(READ, headers={SERVICE_READ_TOKEN_HEADER: "wrong"}).status_code == 401
    assert client.get(READ, headers=[(POLICY.header, key)] * 2).status_code == 401
    assert (
        client.get(
            READ, headers={POLICY.header: key, SERVICE_READ_TOKEN_HEADER: "fixture-service"}
        ).status_code
        == 401
    )
    assert client.get(KEYS, headers=ADMIN | {ADMIN_ROLES_HEADER: "operator"}).status_code == 403
    assert (
        client.post(KEYS, headers=ADMIN | {ADMIN_ROLES_HEADER: "viewer"}, json=BODY).status_code
        == 403
    )
    for path in (KEYS, "/v1/admin/locations", "/v1/service/weather/markers", "/metrics"):
        assert client.get(path, headers={POLICY.header: key}).status_code == 403
        assert client.get(path, headers=ADMIN, params={"key": key}).status_code == 403
    assert client.post(READ, headers={POLICY.header: key}).status_code == 403
    schema = client.app.openapi()["paths"]
    assert {path for path in schema if path.startswith("/v1/weather/")} == POLICY.paths
    for path in POLICY.paths:
        for method in ("GET", "HEAD"):
            assert (
                client.request(method, path.replace("{location_id}", "sample")).status_code == 401
            )


def test_bad_issuance_does_not_create_keys(client):
    for field in (
        {"scopes": ["public:other"]},
        {"scopes": ["admin"]},
        {"per_day": 0},
        {"expires_at": (datetime.now(UTC) - timedelta(hours=1)).isoformat()},
    ):
        assert client.post(KEYS, headers=ADMIN, json=BODY | field).status_code == 422
    assert not client.get(KEYS, headers=ADMIN).json()["data"]


def test_usage_retention_and_default_grants(repository):
    from uuid import uuid4

    from kortravelweather.models import kst_now
    from kortravelweather.repository import PUBLIC_API_KEY_TABLES as tables

    today = kst_now().date()
    key = uuid4()
    with repository.engine.begin() as conn:
        for table in (tables.keys, tables.counters, tables.usage):
            assert not conn.scalar(text(
                "SELECT EXISTS (SELECT 1 FROM pg_class, "
                "aclexplode(coalesce(relacl, acldefault('r', relowner))) AS grants "
                "WHERE oid=to_regclass(:name) AND grantee=0)"
            ), {"name": table.name})
        for days in (89, 90, 91):
            conn.execute(tables.usage.insert().values(
                key_id=key, day=today - timedelta(days=days), operation=READ,
                requests=1, limited=0,
            ))
    repository.purge_expired_history(retention_days=2, purge_sources=False)
    with repository.engine.connect() as conn:
        rows = conn.scalars(text(
            "SELECT day FROM weather_public_api_keys_usage WHERE key_id=:key"
        ), {"key": key})
        assert set(rows) == {today - timedelta(days=n) for n in (89, 90)}


def test_disabled_proxy_or_service_never_opens_reads(repository):
    settings = WeatherSettings(environment="development", admin_token=None, service_read_token=None)
    http = TestClient(create_app(settings, repository))
    assert http.get(READ).status_code == 401
    assert http.get(READ, headers=ADMIN).status_code == 401
    assert http.get(READ, headers={SERVICE_READ_TOKEN_HEADER: "arbitrary"}).status_code == 404
    assert http.post(KEYS, headers=ADMIN, json=BODY).status_code == 401


def test_audit_failure_rolls_back_issuance(client, repository, monkeypatch):
    from kortravelweather_api.routers import public_api_keys
    from sqlalchemy.exc import SQLAlchemyError

    async def unavailable(*args):
        raise SQLAlchemyError("fixture")

    monkeypatch.setattr(public_api_keys, "_audit", unavailable)
    response = client.post(KEYS, headers=ADMIN, json=BODY)
    assert response.status_code == 503
    assert "no-store" in response.headers["cache-control"]
    assert "api_key" not in response.text
    with repository.engine.connect() as conn:
        assert conn.scalar(text("SELECT count(*) FROM weather_public_api_keys")) == 0


async def test_split_roles_do_not_need_to_read_audit_or_keys(repository):
    """감사 INSERT가 암묵적으로 RETURNING을 요구하거나 정리 역할에 키를 열지 않는다."""
    from asyncio import to_thread
    from pathlib import Path
    from uuid import uuid4

    from fastapi import Request
    from kortravelcommon.external_keys.store import issue_public_api_key, purge_public_api_key_usage
    from kortravelweather_api.routers.public_api_keys import _audit
    from sqlalchemy.ext.asyncio import create_async_engine

    from kortravelweather.models import kst_now
    from kortravelweather.repository import PUBLIC_API_KEY_TABLES as tables

    api = "api_" + uuid4().hex
    cleanup = "retention_" + uuid4().hex
    script = Path(__file__).parents[3] / "scripts/grant_external_keys.sql"
    sql = await to_thread(script.read_text, encoding="utf-8")
    engine = create_async_engine(repository.engine.url, hide_parameters=True)
    try:
        async with engine.connect() as conn:
            # 연결을 닫을 때 역할과 부여한 권한까지 함께 롤백한다.
            for role in (api, cleanup):
                await conn.exec_driver_sql(f"CREATE ROLE {role} NOLOGIN")
                await conn.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {role}")
            grants = sql[sql.index("BEGIN;") + 6:sql.index("COMMIT;")]
            for grant in grants.split(";"):
                if grant.strip():
                    await conn.exec_driver_sql(
                        grant.replace(':"api_role"', api).replace(':"retention_role"', cleanup)
                    )
            await conn.exec_driver_sql(f"SET LOCAL ROLE {api}")
            await issue_public_api_key(
                conn, tables, label="fixture", created_by="fixture", per_minute=1, per_day=2,
            )
            await _audit(conn, Request({"type": "http"}), "issue", str(uuid4()), {})
            await conn.exec_driver_sql("RESET ROLE")
            await conn.exec_driver_sql(f"SET LOCAL ROLE {cleanup}")
            assert not await conn.scalar(text(
                "SELECT has_table_privilege('weather_public_api_keys', 'SELECT')"
            ))
            await purge_public_api_key_usage(
                conn, tables, before=kst_now().date() - timedelta(days=90),
            )
    finally:
        await engine.dispose()


def test_all_read_templates_match_service_and_count_only_public_requests(client):
    key, path = issue(client, per_minute=None)
    for template in sorted(POLICY.paths):
        target = template.replace("{location_id}", "not-in-catalog")
        for method in ("GET", "HEAD"):
            public = client.request(method, target, headers={POLICY.header: key})
            internal = client.request(
                method, target, headers={SERVICE_READ_TOKEN_HEADER: "fixture-service"},
            )
            # 빈 DB·필수 인자 누락도 인증 후 동일한 조회와 검증 경로를 거친다.
            assert public.status_code == internal.status_code
            assert public.status_code in {200, 404, 422}
            assert "no-store" in public.headers["cache-control"]
    assert client.portal.call(client.app.state.public_keys.flush)
    usage = client.get(path + "/usage", headers=ADMIN).json()["data"]
    assert {row["operation"]: row["requests"] for row in usage} == dict.fromkeys(POLICY.paths, 2)
