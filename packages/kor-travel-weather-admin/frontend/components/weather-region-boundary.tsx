"use client";

import { useEffect, useMemo, useState } from "react";
import { readRequestId, withRequestId } from "@kor-travel/ui/request-id";
import { ErrorText } from "@kor-travel/ui/request-id-note";
import { readBody } from "@/lib/http";
import { useVWorldMap } from "./vworld-map-view";
import { AdminBoundaryLayer } from "vworld-map-web";
import { sheetCover } from "@/lib/weather-viewport";
import { sdkLevel, type BoundaryRequest, type WeatherBoundary } from "@/lib/weather-boundary";

export function WeatherRegionBoundary({ request }: { request: BoundaryRequest | null }) {
  return request ? <SelectedBoundary key={JSON.stringify(request)} request={request} /> : null;
}

/** 문구의 실제 높이를 알린다. 글자를 키우거나 번호가 여러 줄로 접혀도 상세 카드가 그만큼 비운다. */
function measureStatus(status: HTMLSpanElement | null) {
  const stage = status?.closest<HTMLElement>(".weather-region-stage");
  if (!status || !stage || typeof ResizeObserver === "undefined") return;
  const observer = new ResizeObserver(() => {
    stage.style.setProperty("--weather-boundary-status-height", `${Math.ceil(status.getBoundingClientRect().height)}px`);
  });
  observer.observe(status, { box: "border-box" });
  return () => { observer.disconnect(); stage.style.removeProperty("--weather-boundary-status-height"); };
}

/** 시트가 있을 때 경계를 둘 자리. 지도 단추 아래와 확대 단추 왼쪽이며, 너무 좁아지면 시트만 피한다. */
function sheetPadding(stage: Element | null, bounds: DOMRect, covered: { bottom: number; left: number }) {
  const picker = stage?.querySelector("[data-slot=basemap-picker]")?.getBoundingClientRect();
  const zoom = stage?.querySelector(".maplibregl-ctrl-top-right")?.getBoundingClientRect();
  const top = picker?.height ? picker.bottom - bounds.top + 10 : 14;
  const right = zoom?.width ? bounds.right - zoom.left + 10 : 28;
  const left = covered.left + 28;
  const bottom = covered.bottom + 14;
  const roomy = bounds.height - bottom - top >= 80 && bounds.width - left - right >= 120;
  return { top: roomy ? top : 14, right: roomy ? right : 28, bottom, left };
}

function SelectedBoundary({ request }: { request: BoundaryRequest }) {
  const map = useVWorldMap();
  const [boundary, setBoundary] = useState<WeatherBoundary | null>(null);
  const data = useMemo(() => boundary ? { type: "FeatureCollection" as const, features: [boundary.feature] } : null, [boundary]);
  const [message, setMessage] = useState("");
  // react-doctor-disable-next-line react-doctor/no-set-state-after-await-in-effect -- JSON await 직후·catch의 모든 갱신은 signal.aborted를 검사하고 cleanup이 abort한다. 늦은 응답 회귀로 검산한다.
  useEffect(() => {
    if (!map || !request) return;
    const controller = new AbortController();
    const root = map.getContainer();
    const stage = root.closest(".weather-region-stage");
    let manualMove = false;
    const move = (event: { originalEvent?: unknown }) => { if (event.originalEvent) manualMove = true; };
    map.on("movestart", move);
    setMessage("행정 경계 확인 중");
    const params = new URLSearchParams({ lat: String(request.latitude), lon: String(request.longitude), level: request.level });
    void fetch(`/api/region-boundary?${params}`, { signal: controller.signal, cache: "no-store" })
      .then(async response => {
        const { data: result } = await readBody<{ data?: WeatherBoundary | null; detail?: string }>(response);
        if (controller.signal.aborted) return;
        if (!response.ok || !result?.data) {
          setMessage(withRequestId(result?.detail ?? (response.ok && result ? "행정 경계 자료가 없습니다." : "행정 경계를 읽지 못했습니다."), readRequestId(result, response.headers)));
          return;
        }
        const value = result.data;
        setBoundary(value); setMessage(`${value.name} 경계`);
        if (manualMove) return;
        const bounds = root.getBoundingClientRect();
        const { width, height } = bounds;
        if (width < 120 || height < 120) return;
        const covered = sheetCover(root);
        // 시트를 펴 두었거나 글자가 커서 지도가 거의 남지 않으면 옮기지 않는다.
        if (covered.bottom && height - covered.bottom < 100) return;
        const detail = stage?.querySelector(".kt-map-detail")?.getBoundingClientRect();
        map.fitBounds([[value.bbox[0], value.bbox[1]], [value.bbox[2], value.bbox[3]]], {
          padding: covered.bottom || covered.left ? sheetPadding(stage, bounds, covered)
            : { top: 56, left: 28, right: Math.min(width - 120, Math.max(28, detail ? bounds.right - detail.left + 12 : Math.min(480, width * 0.45))), bottom: 40 },
          maxZoom: 16, duration: 500,
        });
      }).catch(() => { if (!controller.signal.aborted) setMessage("행정 경계를 읽지 못했습니다."); });
    return () => {
      controller.abort(); map.off("movestart", move);
    };
  }, [map, request]);
  return <>
    {boundary && data && <AdminBoundaryLayer id="weather-boundary" level={sdkLevel[request.level]}
      data={data} selectedCode={boundary.code}
      selectedFillColor="rgba(37,99,235,0.20)" selectedLineWidth={3} />}
    {message ? <span ref={measureStatus} className="weather-boundary-status" data-ready={Boolean(boundary)} role="status"><ErrorText>{message}</ErrorText></span> : null}
  </>;
}
