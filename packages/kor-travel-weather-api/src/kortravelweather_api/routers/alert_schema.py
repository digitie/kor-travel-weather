"""PinVi가 고정한 기본 응답을 유지하고 opt-in 응답만 별도 참조로 공개한다."""

from copy import deepcopy
from typing import Any

from .weather import AlertFields


def add_alert_schemas(schema: dict[str, Any]) -> None:
    components = schema["components"]["schemas"]
    fields = set(AlertFields.model_fields)
    extra = {
        "WeatherValueOut": fields,
        "WeatherMarkerAlertOut": fields | {"issued_at", "valid_from", "valid_until"},
        "ScopedAlertEventOut": {"scope"},
        **{name: {"alert_context"} for name in (
            "WeatherMarkerOut", "WeatherMarkerCompactOut", "ResolvedWeatherOut",
            "NearbyOut", "DetailAlertSection", "Meta",
        )},
    }
    # 확장 필드를 가진 DTO와 그 DTO까지의 envelope 경로만 복사한다.
    nested = set(extra) | {"AlertEventsOut", "DetailBatchData", "DetailBundle"}
    prefix = "#/components/schemas/"

    def extended(ref: str) -> str:
        name = ref.removeprefix(prefix)
        new_name = f"Area{name}"
        if new_name not in components:
            clone = deepcopy(components[name])
            components[new_name] = clone
            clone["title"] = new_name
            rewrite(clone)
        return prefix + new_name

    def rewrite(node: Any) -> None:
        if isinstance(node, list):
            for value in node:
                rewrite(value)
        elif isinstance(node, dict):
            if node.get("$ref", "").removeprefix(prefix) in nested:
                node["$ref"] = extended(node["$ref"])
            for value in node.values():
                rewrite(value)

    for path, method in (
        ("/v1/weather/markers", "get"),
        ("/v1/weather/locations/{location_id}/latest", "get"),
        ("/v1/weather/nearby", "get"),
        ("/v1/weather/resolve", "get"),
        ("/v1/weather/alert-events", "get"),
        ("/v1/service/weather/locations/batch", "post"),
    ):
        ok = schema["paths"][path][method]["responses"]["200"]
        base = ok["content"]["application/json"]["schema"]["$ref"]
        ok["x-include-partial-schema"] = {"$ref": extended(base)}
        if "x-compact-schema" in ok:
            ok["x-compact-include-partial-schema"] = {
                "$ref": extended(ok["x-compact-schema"]["$ref"]),
            }

    for name, added in extra.items():
        for field in added:
            del components[name]["properties"][field]
    status = components["ScopedAlertEventOut"]["properties"]["scope_status"]
    del status["enum"]
    status["const"] = "verified"
