from datetime import UTC, datetime

import pytest

from kortravelweather.alert_area_mapping import (
    area_index,
    area_mapping,
    candidate_areas,
    known_bjd,
    location_areas,
    scope_at,
)
from kortravelweather.models import KST


def test_official_busans_whole_districts_do_not_cross_groups():
    areas = area_index()
    assert areas["L1082500"]["bjd_prefixes"] == ["26290", "26350", "26500", "26710"]
    assert "L1082500" in candidate_areas("2635010100")
    assert "L1082700" not in candidate_areas("2635010100")
    assert "L1082700" in candidate_areas("2611010100")
    assert "L1082500" not in candidate_areas("2611010100")


def test_official_hierarchy_separates_same_named_gwangju_and_goseong():
    areas = area_index()
    assert all(code.startswith("41") for code in areas["L1013400"]["bjd_prefixes"])
    assert areas["L1013400"]["bjd_prefixes"]
    assert "L1130100" not in areas
    assert all(code[:2] in {"12", "29"} for code in areas["L1180100"]["bjd_prefixes"])
    assert "L1013400" not in candidate_areas("29")
    assert all(code.startswith("51") for code in areas["L1022200"]["bjd_prefixes"])
    assert all(code.startswith("48") for code in areas["L1082300"]["bjd_prefixes"])
    assert areas["L1022200"]["parent_code"] != areas["L1082300"]["parent_code"]


def test_partial_or_ambiguous_provincial_coverage_stays_unknown():
    assert area_index()["L1013700"]["scope_status"] == "unknown"
    for area in area_index().values():
        if any(word in area["area_name"] for word in ["산지", "평지"]):
            assert area["scope_status"] == "unknown"
    assert len(area_mapping()["areas"]) == 416


def test_bjd_namespace_and_official_administration_are_required():
    assert known_bjd("26") and known_bjd("26350") and known_bjd("2635010100")
    assert not known_bjd("11B10101") and not known_bjd("L1082500")
    assert not known_bjd("99999") and not known_bjd("42190")
    assert candidate_areas("99999") == []
    assert candidate_areas("L1082500") == []


def test_mapping_is_only_valid_during_official_registry_interval():
    assert scope_at("L1082500", datetime(2026, 11, 6, tzinfo=KST))
    assert scope_at("L1082500", datetime(2024, 5, 1, tzinfo=KST)) is None
    assert scope_at("L1082500", None) is None
    assert scope_at("UNKNOWN", datetime(2026, 11, 6, tzinfo=KST)) is None


def test_source_evidence_is_official_and_byte_identified():
    sources = area_mapping()["sources"]
    assert sources["zones"]["sha256"] == (
        "9e79115c1a56759c4434c7c2a3e210c1ac099b3bec0c9b99e66a3ca48fa055b7"
    )
    assert sources["registry"]["sha256"] == (
        "ae83ed379516c20b2385fed8bb0aef14c39a59392269aee644057986493a3eaa"
    )
    assert sources["juso"]["sha256"] == (
        "901afdd83f1a2dfdbd85eca4223aae2cef8fceb7692277c067d8779613d23039"
    )
    assert all(
        area["bjd_prefixes"] for area in area_index().values() if area["scope_status"] == "verified"
    )


def test_unverified_dong_suffix_is_unknown_even_with_real_district_prefix():
    assert not known_bjd("2635099999")
    assert candidate_areas("2635099999") == []


def test_current_administrative_mapping_does_not_certify_2020():
    assert scope_at("L1020000", datetime(2020, 11, 5, tzinfo=KST)) is None


def test_canonical_aggregate_codes_are_separate_from_individual_bjd():
    assert known_bjd("2600000000") and known_bjd("2635000000")
    assert candidate_areas("2600000000") == candidate_areas("26")
    assert candidate_areas("2635000000") == candidate_areas("26350")


def test_registry_delta_does_not_guess_replacements_or_parents():
    data = area_mapping()
    changes = data["changes"]
    assert {k: len(v) for k, v in changes.items()} == {"added": 53, "removed": 50, "changed": 12}
    assert "L1050300" in changes["removed"]
    assert "L1180200" in changes["added"]
    assert area_index()["L1180200"]["code_valid_from"] == "202611250900"
    assert area_index()["S1231300"]["code_valid_from"] == "202612211400"
    assert not set(changes["removed"]).intersection(area_index())
    for code in changes["added"] + changes["changed"]:
        area = area_index()[code]
        if code.startswith("S"):
            assert area["scope_status"] == "unknown"
            assert not area["bjd_prefixes"]
            assert "parent_code" not in area


def test_inherited_areas_are_traceable_to_previous_mapping():
    data = area_mapping()
    assert "guide" not in data["sources"]
    assert data["sources"]["previous"]["version"] == "official-260601-juso-202605-v1"
    assert len(area_index()) == len(data["areas"])
    verified = [a for a in data["areas"] if a["scope_status"] == "verified"]
    assert len(verified) == 153 + 33
    for area in verified:
        assert area["parent_code"] in area_index()
        assert area["area_code"].startswith("L")


def test_subarea_requires_opt_in_and_valid_parent():
    at = datetime(2026, 12, 26, tzinfo=KST)
    areas = {a["area_name"]: c for c, a in area_index().items()}
    mountain = areas["강릉산지"]
    assert mountain not in candidate_areas("51150")
    assert mountain in candidate_areas("51150", include_partial=True)
    assert scope_at(mountain, at) is None
    assert scope_at(mountain, at, include_partial=True)["scope_status"] == "partial"
    assert scope_at(mountain, datetime(2020, 1, 1, tzinfo=KST), include_partial=True) is None
    assert area_index()[mountain]["scope_status"] == "unknown"
    assert {m.area_code for m in location_areas("5115000000", at=at) if m.scope == "partial"} == {
        mountain,
        areas["강릉평지"],
    }


def test_location_never_expands_a_province_or_a_bad_suffix():
    for code in ("26", "2600000000", "2635099999", "11B10101", None):
        assert location_areas(code) == []
    assert location_areas(None, sigungu="고성군") == []
    assert location_areas("2635099999", sido="강원", sigungu="고성군") == []
    assert location_areas("2635010100") == location_areas("2635000000") != []


def test_name_fallback_is_scoped_to_province():
    def codes(sido, sigungu):
        return {m.area_code for m in location_areas(None, sido=sido, sigungu=sigungu)}

    assert "L1022200" in codes("강원특별자치도", "고성군")
    assert "L1022200" not in codes("경남", "고성군")
    assert "L1082300" in codes("경상남도", "고성군")
    assert "L1013400" in codes("경기도", "광주시")
    assert "L1013400" not in codes("광주광역시", "광주시")
    assert "L1013800" in codes("경기", "용인시 처인구")


def test_island_and_elevation_are_partial_and_no_sea_is_assigned():
    def partial(district):
        return {
            area_index()[m.area_code]["area_name"]
            for m in location_areas(district + "00000")
            if m.scope == "partial"
        }

    assert {"제주도산지", "제주시중산간"} <= partial("50110")
    assert "서귀포시중산간" not in partial("50110")
    assert "제주시중산간" not in partial("50130")
    assert "군산어청도" in partial("52130")
    assert "추자도" not in partial("50130")
    for district in area_mapping()["known_district_codes"]:
        assert all(m.area_code.startswith("L") for m in location_areas(district + "00000"))


def test_retired_verified_history_is_half_open_and_never_a_current_location():
    from datetime import timedelta

    data = area_mapping()
    start = datetime.fromisoformat(data["mapping_valid_from"])
    end = datetime(2026, 11, 25, 9, tzinfo=KST)
    tick = timedelta(microseconds=1)
    history = data["historical"]["areas"]
    assert len(history) == 25
    for old in history:
        code = old["area_code"]
        assert code not in area_index()
        assert not scope_at(code, start - tick)
        assert scope_at(code, start) == old
        assert scope_at(code, (end - tick).astimezone(UTC)) == old
        assert not scope_at(code, end, include_partial=True)
        assert not scope_at(code, end + tick)
        for prefix in old["bjd_prefixes"]:
            assert code in candidate_areas(prefix)
            assert code in candidate_areas(prefix.ljust(10, "0"), include_partial=True)
            links = location_areas(prefix.ljust(10, "0"), at=end)
            assert code not in {m.area_code for m in links}
    assert "L1130100" in candidate_areas("29")
    assert "L1130100" not in candidate_areas("41610")


def linked(code=None, sido=None, sigungu=None):
    at = datetime(2027, 1, 2, tzinfo=KST)
    return {
        (area_index()[m.area_code]["area_name"], m.scope)
        for m in location_areas(code, sido=sido, sigungu=sigungu, at=at)
    }


@pytest.mark.parametrize("code", ["2220001", "L1022500", "51150", "", "511501010", "51150101001"])
def test_only_ten_digits_are_a_legal_dong_code(code):
    # VWorld 도로명 항목의 level4LC는 7자리 도로명 코드다. 시군구 이름으로 잇는다.
    by_name = linked(code, "강원특별자치도", "강릉시")
    assert by_name == linked("5115010100") != set()
    assert not linked(code)


def test_ten_digit_code_wins_over_a_conflicting_name():
    assert linked("2635010100", "강원", "강릉시") == linked("2635010100")


@pytest.mark.parametrize(
    "new, old, name, expected",
    [
        (
            "1281025021",
            "4684025021",
            "무안군",
            {("무안", "exact"), ("무안북부", "partial"), ("무안남부", "partial")},
        ),
        ("1271025000", "4671025000", "담양군", {("담양", "exact")}),
        ("1213010100", "4613010100", "여수시", {("여수", "partial"), ("거문도.초도", "partial")}),
        (
            "1287025000",
            "4691025000",
            "신안군",
            {("신안(흑산면 제외)", "partial"), ("흑산도.홍도", "partial")},
        ),
        ("1221010100", "2911010100", "동구", {("광주", "exact"), ("광주동부", "exact")}),
        ("1233010100", "2920010100", "광산구", {("광주", "exact"), ("광주서부", "exact")}),
    ],
)
def test_merged_jeonnam_gwangju_accepts_new_and_old_codes(new, old, name, expected):
    expected = expected | {("전남광주통합시", "exact")}
    assert linked(new) == expected
    assert linked(None, "전남광주통합특별시", name) == expected
    assert linked("2220001", "광주광역시" if old.startswith("29") else "전남", name) == expected
    assert linked(old[:5] + "00000") == expected


def test_every_land_district_is_linked_except_the_split_old_junggu():
    # 시도 구역 하나만 이어지면 위치의 대응으로 치지 않는다.
    at = datetime(2027, 1, 2, tzinfo=KST)
    unlinked = {
        code
        for code in area_mapping()["known_district_codes"]
        if not any(
            len(prefix) >= 5
            for m in location_areas(code + "00000", at=at)
            for prefix in scope_at(m.area_code, at, include_partial=True)["bjd_prefixes"]
        )
    }
    # 인천 옛 중구는 두 특보구역에 나뉜다.
    assert unlinked == {"28110"}
    assert linked("3017010100") == {("대전", "exact")}
    assert linked("4794025000") == {("경상북도", "exact"), ("울릉도.독도", "exact")}


@pytest.mark.parametrize(
    "code, area",
    [
        ("2812510100", "인천남부"),
        ("2814010100", "인천남부"),
        ("2817710100", "인천남부"),
        ("2818510100", "인천남부"),
        ("2820010100", "인천남부"),
        ("2811010100", "인천남부"),
        ("2811014700", "인천영종"),
        ("2815510100", "인천영종"),
        ("2823710100", "인천북부"),
        ("2824510100", "인천북부"),
        ("2826010100", "인천북부"),
        ("2827510100", "인천북부"),
        ("2829010100", "인천북부"),
    ],
)
def test_incheon_new_and_existing_districts(code, area):
    links = location_areas(code, at=datetime(2027, 1, 2, tzinfo=KST))
    assert {m.scope for m in links} == {"exact"}
    assert {m.area_code for m in links} == {
        "L1110000",
        "L1110100",
        next(k for k, v in area_index().items() if v["area_name"] == area),
    }


def test_incheon_names_and_islands():
    assert linked("3152001", "인천광역시", "서해구") == linked("2827510100")
    assert linked(None, "인천", "남동구") == linked("2820010100")
    assert linked("3152001", "인천광역시", "중구") == set()
    assert linked("2871025021") == {("인천", "exact"), ("강화", "partial")}
    assert linked("2872031021") == {("인천", "exact")} | {
        (name, "partial") for name in ("옹진", "서해5도", "백령도.대청도", "연평도.우도")
    }


def test_gyeonggi_split_cities_and_chuja_island_are_linked():
    assert linked("4183025021") == {
        ("경기도", "exact"),
        ("양평", "exact"),
        ("양평동부", "partial"),
        ("양평서부", "partial"),
    }
    # 별표 9 원문은 파주남부의 동 목록이 끊겨 있어 시 전체 구역도 일부로 둔다.
    assert linked("2220001", "경기도", "파주시") == {("경기도", "exact")} | {
        (name, "partial") for name in ("파주", "파주동북부", "파주서북부", "파주남부")
    }
    assert ("추자도", "partial") in linked("5011032021")
    assert ("추자도", "partial") in linked("2220001", "제주특별자치도", "제주시")


def test_split_junggu_is_resolved_by_dong():
    assert "L1110110" in candidate_areas("2811014700")
    assert "L1110120" not in candidate_areas("2811014700")
    assert {"L1110110", "L1110120"} <= set(candidate_areas("28110"))
    assert candidate_areas("2811000000") == candidate_areas("28110")
    assert "2811014700" in area_index()["L1110110"]["bjd_prefixes"]


@pytest.mark.parametrize("sigungu", [None, "", "세종시", "세종특별자치시"])
def test_sejong_is_whole_city_with_two_partial_areas(sigungu):
    expected = {("세종", "exact"), ("세종북부", "partial"), ("세종남부", "partial")}
    assert linked("3611010100") == expected
    assert linked("3258001", "세종특별자치시", sigungu) == expected
    assert not linked(None, "경기도", sigungu)


def test_goseong_in_two_provinces_and_dongs_without_road_addresses():
    gangwon = linked("3350001", "강원특별자치도", "고성군")
    gyeongnam = linked("4338001", "경상남도", "고성군")
    assert gangwon == linked("5182025021") and gyeongnam == linked("4882025021")
    assert ("고성산지", "partial") in gangwon and ("고성", "exact") in gyeongnam
    assert not gangwon & gyeongnam - {("고성", "exact")}
    # 도로명주소가 없는 간성읍 진부리와, 리를 뺀 읍면 코드도 공식 법정동이다.
    assert linked("5182025034") == linked("5182033000") == gangwon


def test_city_with_general_districts_uses_the_named_district_or_common_areas():
    whole = linked("4146110100")
    assert ("용인", "exact") in whole
    for name in ("용인시 처인구", "용인시처인구", "용인시"):
        assert linked("3196001", "경기도", name) == whole
    assert ("청주", "exact") in linked("3200001", "충청북도", "청주시 상당구")
    assert not linked("3196001", "경기도", "용인시 없는구")


def test_metropolitan_district_names_stay_in_their_city():
    assert linked("3000001", "부산광역시", "강서구") == linked("2644010100")
    assert linked("3000001", "서울특별시", "강서구") == linked("1150010100")
    assert linked("3000001", "부산", "강서구") != linked("3000001", "서울", "강서구")
