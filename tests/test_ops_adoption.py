"""운영 콘솔 최신 평가 조회의 비용과 상태 범위."""

from kortravelweather_api.ops_graphql import OPERATIONS


def test_catalog_limits_both_tick_queries_without_hiding_any_state() -> None:
    document = OPERATIONS["KtOpsWeatherCatalog"]
    assert document.count("ticks(") == 2
    assert document.count("ticks(limit: 1, statuses: [STARTED, SKIPPED, SUCCESS, FAILURE])") == 2
    assert "afterTimestamp" not in document
