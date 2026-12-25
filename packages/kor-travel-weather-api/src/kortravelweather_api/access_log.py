"""접근 로그와 오류 로그에서 위치, 검색어, 키 값을 가린다. 규칙과 필터는 공용 패키지의 것이다.

DB 오류에 붙는 조회 값은 ``WeatherRepository``가 engine에서 뺀다.
앞단(proxy, gateway)의 접근 로그는 여기서 가릴 수 없다. 그쪽 형식에서 query를 빼야 한다.
"""

from kortravelcommon.ops.redaction import Redactor
from kortravelcommon.web.access_log import install_access_log_redaction

#: 이 API가 받는 이름에 잘못 쓰기 쉬운 이름을 더한다. 키와 토큰 이름은 공용 규칙이 이미 가린다.
_PRIVATE_PARAMS = (
    "lat", "lon", "lng", "latitude", "longitude", "x", "y", "bbox", "q", "query", "search",
    "min_lon", "min_lat", "max_lon", "max_lat",
)
REDACTOR = Redactor(extra_query_params=_PRIVATE_PARAMS)


def install_log_redaction() -> None:
    """uvicorn과 httpx의 logger에 필터를 붙인다. 여러 번 불러도 하나만 붙는다."""
    install_access_log_redaction(REDACTOR)
