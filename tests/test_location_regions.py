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
    # 구가 빠졌거나 나뉘거나 합쳐진 옛 시군구는 지금 시군구로 정해질 때만 잇는다.
    ("경기도 화성시 송산면 고정리 산 1", "41591"), ("경기 화성시 반송동", "41597"),
    ("경기 화성시 동탄구 동탄대로 1", "41597"), ("경기 수원시 세류동", "41113"),
    ("인천 중구 을왕동", "28155"), ("인천광역시 중구 신포동", "28125"),
    ("인천 영종구 을왕동", "28155"), ("인천 동구 방축로 1", "28125"),
    ("인천 서구 검암동", "28275"), ("인천 서구 백석동", "28290"),
    ("전남 신안군 흑산면", "12870"), ("광주광역시 동구 금남로 1", "12210"),
    ("인천 중구 공항로 272", None), ("인천 서구", None), ("경기 화성시 없는동", None),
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
        # 코드와 이름을 함께 틀리게 적는 것은 따로 적은 지명이 잡는다.
        place = "".join(row["place"].split())
        assert place.startswith("".join(row["district"].split()[1:])), key
        region = location_region(key, row["latitude"], row["longitude"], None)
        assert region is not None and region.evidence == "reviewed_region"
        assert region.district_code == row["district_code"]
        assert location_areas(region.bjd_code)
        assert location_region(key, row["latitude"] + 0.02, row["longitude"], None) is None
    assert location_region("unlisted", 37, 127, None) is None


def test_renamed_districts_point_only_at_current_ones():
    """나뉘거나 합쳐진 옛 시군구와 구를 둔 시의 읍면동은 지금 특보구역에 이어진다."""
    from kortravelweather.location_regions import _renamed_districts

    current = {
        code: names for code, names in area_mapping()["district_names"].items()
        if location_areas(code + "00000")
    }
    for (_, sigungu), dongs in _renamed_districts().items():
        codes = set(dongs.values())
        assert codes <= current.keys(), sigungu
        # 통째로 바뀐 곳은 하나, 나뉜 곳은 둘 이상이다.
        assert (len(codes) == 1) is ("" in dongs)
