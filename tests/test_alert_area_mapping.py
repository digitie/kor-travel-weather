from datetime import UTC, datetime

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
    assert areas["L1180100"]["bjd_prefixes"] == []
    assert "L1013400" not in candidate_areas("29")
    assert all(code.startswith("51") for code in areas["L1022200"]["bjd_prefixes"])
    assert all(code.startswith("48") for code in areas["L1082300"]["bjd_prefixes"])
    assert areas["L1022200"]["parent_code"] != areas["L1082300"]["parent_code"]


def test_partial_or_ambiguous_provincial_coverage_stays_unknown():
    assert area_index()["L1110100"]["scope_status"] == "unknown"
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
        assert area["scope_status"] == "unknown"
        assert not area["bjd_prefixes"]
        assert "parent_code" not in area
    assert not location_areas("46710")
    assert not location_areas("29110")
    assert not scope_at("L1180200", datetime(2026, 12, 26, tzinfo=KST))


def test_inherited_areas_are_traceable_to_previous_mapping():
    data = area_mapping()
    assert "guide" not in data["sources"]
    assert data["sources"]["previous"]["version"] == "official-260601-juso-202605-v1"
    assert len(area_index()) == len(data["areas"])
    verified = [a for a in data["areas"] if a["scope_status"] == "verified"]
    assert len(verified) == 153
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
    assert {m.area_code for m in location_areas("51150", at=at) if m.scope == "partial"} == {
        mountain,
        areas["강릉평지"],
    }


def test_location_never_expands_a_province_or_a_bad_suffix():
    for code in ("26", "2600000000", "2635099999", "11B10101", None):
        assert location_areas(code) == []
    assert location_areas(None, sigungu="고성군") == []
    assert location_areas("2635099999", sido="강원", sigungu="고성군") == []
    assert location_areas("2635010100") == location_areas("26350")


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
            for m in location_areas(district)
            if m.scope == "partial"
        }

    assert {"제주도산지", "제주시중산간"} <= partial("50110")
    assert "서귀포시중산간" not in partial("50110")
    assert "제주시중산간" not in partial("50130")
    assert "군산어청도" in partial("52130")
    assert "추자도" not in partial("50130")
    for district in area_mapping()["known_district_codes"]:
        assert all(m.area_code.startswith("L") for m in location_areas(district))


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
            assert not location_areas(prefix, at=end)
    assert "L1130100" in candidate_areas("29")
    assert "L1130100" not in candidate_areas("41610")


def test_new_muan_does_not_inherit_a_same_name_match():
    assert not location_areas("46840")
    assert not location_areas(None, sido="전남", sigungu="무안군")
    assert "L1053400" in candidate_areas("46840")
    for code, area in area_index().items():
        if code.startswith("L118"):
            assert "parent_code" not in area and not area["bjd_prefixes"]
            assert not scope_at(code, datetime(2026, 12, 26, tzinfo=KST), include_partial=True)
            assert code not in candidate_areas("46840", include_partial=True)
