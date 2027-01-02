"""주소를 찾지 못한 위치의 시군구."""

import pytest

from kortravelweather.alert_area_mapping import area_mapping, location_areas
from kortravelweather.location_regions import location_region, reviewed_regions


@pytest.mark.parametrize(("address", "code"), [
    ("부산광역시 동구 충장대로 314 (좌천동)", "26170"),
    ("인천 옹진군 덕적면 울도리 85번지", "28720"),
    ("경남 창원시 성산구 적현로 424", "48123"),
    ("전남광주통합특별시 신안군 흑산면 홍도1길 51-3", "12870"),
    ("세종특별자치시 한누리대로 2130", "36110"),
    # 강원과 경남에 모두 있는 이름도 시도로 가린다.
    ("강원특별자치도 고성군 거진읍", "51820"), ("경남 고성군 고성읍", "48820"),
    # 한 시군구로 정해지지 않으면 짐작하지 않는다.
    ("경남 창원시 적현로 424", None), ("고성군 거진읍", None), ("제주해협", None),
    ("", None), (None, None),
])
def test_the_source_address_names_one_district(address, code):
    region = location_region("x", 37, 127, address)
    assert (region and region.district_code) == code
    assert region is None or region.evidence == "source_address"


def test_the_reviewed_table_is_consistent_and_only_used_where_it_was_written():
    names = area_mapping()["district_names"]
    assert reviewed_regions()
    for key, row in reviewed_regions().items():
        # 사람이 읽는 이름과 쓰는 코드가 어긋나지 않는다.
        assert row["district"] == names[row["district_code"]]
        region = location_region(key, row["latitude"], row["longitude"], None)
        assert region is not None and region.evidence == "reviewed_region"
        assert region.district_code == row["district_code"]
        assert location_areas(region.bjd_code)
        assert location_region(key, row["latitude"] + 0.02, row["longitude"], None) is None
    assert location_region("unlisted", 37, 127, None) is None
