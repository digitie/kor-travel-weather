"use client";

import { splitRequestId } from "@kor-travel/ui/request-id";
import { ErrorText, RequestIdNote } from "@kor-travel/ui/request-id-note";
import {
  Bell,
  CalendarDays,
  Cloud,
  Crosshair,
  Eye,
  Timer,
} from "lucide-react";
import type { Map as MapLibreMap } from "maplibre-gl";
import { useEffect, useMemo, useRef, useState } from "react";
import {
  MapDetailOverlay,
  MapFilterBar,
  MapFilterPanel,
  MapKindFilter,
  MapSearchFields,
  MapStage,
  MapTabs,
  MapTabPanel,
  MapViewTabs,
  MapWorkspace,
  type MapViewportReadout,
} from "@kor-travel/ui/map-controls";
import { scheduleMapResize } from "@kor-travel/ui/map-engine";
import { useMediaQuery } from "@kor-travel/ui/use-media-query";
import { RefreshButton } from "@kor-travel/ui/refresh-button";

import {
  FORECAST_DETAIL_LIMIT,
  forecastWindowEnd,
  forecastWindowStart,
  getCompactMarkers,
  getForecast,
  getLatest,
  getProviders,
  Location,
  WeatherKind,
  WeatherValue,
  type WeatherMarkerCompact,
  type WeatherMarkerValue,
  type WeatherRegionProjection,
} from "@/lib/api";
import { useLocationCatalog } from "@/lib/location-catalog";
import { createMarkerQueue, markerFetchOrder, type MarkerQueue } from "@/lib/weather-marker-queue";
import { estimateViewport, sheetOffset, viewportCenter, type MapViewport } from "@/lib/weather-viewport";
import {
  VWorldMapView,
  VWorldWeatherClusters,
  VWorldWeatherMarker,
} from "@/components/vworld-map-view";
import {
  weatherRegionNote,
  weatherRepresentatives,
  weatherRegionLevel,
  weatherSelectionLoading,
} from "@/lib/weather-regions";
import { WeatherDetails } from "./weather-details";
import { WeatherSheet } from "./weather-map-sheet";
import { WeatherRegionBoundary } from "./weather-region-boundary";
import { boundaryForSelection, boundaryLevel, type BoundaryRequest } from "@/lib/weather-boundary";
import { weatherConditionIcon, type WeatherCondition, type WeatherMarkerStatus } from "@/lib/weather-clusters";

import {
  SourceMultiSelect,
  type SourceOption,
} from "@/components/source-multi-select";
import { errorText, failureText } from "@/lib/error-text";
import { weatherNotices } from "@/lib/weather-alerts";
import { WeatherNotices } from "./weather-notices";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { DetailList } from "@/components/detail-list";
import { EmptyState } from "@/components/empty-state";
import { HelpTip } from "@/components/help-tip";

type WeatherMapProps = {
  locations: Location[];
  regionProjection?: WeatherRegionProjection | null;
  catalogLoading?: boolean;
  catalogError?: string | null;
  onRetryCatalog?: () => void;
};

type RegionCardRect = {
  left: number;
  top: number;
  width: number;
  height: number;
  /** 제 위치에서 비켜도 되는 거리(px). 없으면 제한하지 않는다. */
  reach?: number;
};
// 원좌표는 유지한다. 대표 카드마다 이웃에 붙는 가까운 자리(최대 169곳)와 격자(최대 128곳)만 검사하고,
// 자리가 없거나 `reach`보다 멀면 놓지 않는다. 놓지 않은 카드는 다른 카드의 자리를 막지 않는다.
function layoutWeatherRegionCards(
  cards: RegionCardRect[],
  width: number,
  height: number,
  reserved: RegionCardRect[] = [],
  points = false,
) {
  const gap = 8;
  // 이웃에 딱 붙인 자리가 소수점 오차로 겹침이 되지 않게 0.01px을 봐준다.
  const near = gap - 0.01;
  const overlaps = (a: RegionCardRect, b: RegionCardRect) =>
    a.left < b.left + b.width + near &&
    a.left + a.width + near > b.left &&
    a.top < b.top + b.height + near &&
    a.top + a.height + near > b.top;
  const place = (card: RegionCardRect, occupied: RegionCardRect[]) => {
    const candidates: RegionCardRect[] = [];
    if (points) {
      // 개별 지점은 원점을 우선하고 가까운 자리만 찾는다. 화면 밖 지점을 끌어오지 않는다.
      if (card.left + card.width < 0 || card.left > width || card.top + card.height < 0 || card.top > height)
        return { x: 0, y: 0, placed: true };
      candidates.push(card);
      for (const [dx, dy] of [[0, -1], [0, 1], [-1, 0], [1, 0], [-1, -1], [1, -1], [-1, 1], [1, 1]]) {
        const left = card.left + dx * (card.width + gap);
        // 묶음이 카드보다 높거나 중심이 반 픽셀 어긋나도 위아래 간격을 확보한다.
        const top = card.top + dy * (card.height + 2 * gap);
        if (left >= gap && left + card.width <= width - gap && top >= gap && top + card.height <= height - gap)
          candidates.push({ ...card, left, top });
      }
    } else if (card.width <= width - gap * 2 && card.height <= height - gap * 2) {
      const maxLeft = width - card.width - gap;
      const maxTop = height - card.height - gap;
      const home = {
        left: Math.max(gap, Math.min(maxLeft, card.left)),
        top: Math.max(gap, Math.min(maxTop, card.top)),
      };
      // 가장 적게 비키는 자리는 원래 자리이거나 이미 놓인 카드·조작 단추의 변에 붙은 자리다.
      const closest = (from: number, max: number, edges: number[]) =>
        [from, ...edges.filter((edge) => edge >= gap && edge <= max)]
          .sort((a, b) => Math.abs(a - from) - Math.abs(b - from))
          .slice(0, 13);
      const lefts = closest(home.left, maxLeft, occupied.flatMap((other) =>
        [other.left - card.width - gap, other.left + other.width + gap]));
      const tops = closest(home.top, maxTop, occupied.flatMap((other) =>
        [other.top - card.height - gap, other.top + other.height + gap]));
      for (const top of tops)
        for (const left of lefts) candidates.push({ ...card, left, top });
      // 가까운 자리가 모두 찼을 때만 쓰이는 먼 자리다.
      const limit = candidates.length + 128;
      for (
        let top = gap;
        top <= height - card.height - gap && candidates.length < limit;
        top += card.height + gap
      )
        for (
          let left = gap;
          left <= width - card.width - gap && candidates.length < limit;
          left += card.width + gap
        )
          candidates.push({ ...card, left, top });
      candidates.sort(
        (a, b) =>
          Math.hypot(a.left - card.left, a.top - card.top) -
          Math.hypot(b.left - card.left, b.top - card.top),
      );
    }
    const placed = candidates.find(
      (candidate) => Math.hypot(candidate.left - card.left, candidate.top - card.top) <= (card.reach ?? Infinity)
        && !occupied.some((other) => overlaps(candidate, other)),
    ) ?? (points ? card : undefined);
    if (placed) occupied.push(placed);
    return {
      x: placed ? placed.left - card.left : 0,
      y: placed ? placed.top - card.top : 0,
      placed: Boolean(placed),
    };
  };
  const arrange = (order: number[]) => {
    const occupied = [...reserved];
    const offsets: ReturnType<typeof place>[] = [];
    for (const index of order) offsets[index] = place(cards[index], occupied);
    return offsets;
  };
  const cost = (offset: ReturnType<typeof place>) =>
    offset.placed ? offset.x ** 2 + offset.y ** 2 : Infinity;
  const order = cards.map((_, index) => index);
  let best = arrange(order);
  if (points) return best;
  // 먼저 놓인 카드가 자리를 다 차지하면 나중 카드가 멀리 밀린다. 가장 멀리 밀린(또는 숨은) 카드를
  // 먼저 놓아 다시 배치하고, 숨은 카드가 적고 비켜난 거리가 짧은 쪽을 쓴다.
  const hidden = (offsets: typeof best) => offsets.filter((offset) => !offset.placed).length;
  const moved = (offsets: typeof best) =>
    offsets.reduce((sum, offset) => sum + offset.x ** 2 + offset.y ** 2, 0);
  let current = best;
  for (let round = 0; round < (cards.length > 40 ? 0 : 16); round += 1) {
    const worst = order.reduce((a, b) => (cost(current[b]) > cost(current[a]) ? b : a), order[0]);
    if (order[0] === worst || cost(current[worst]) === 0) break;
    order.splice(order.indexOf(worst), 1);
    order.unshift(worst);
    current = arrange(order);
    if (hidden(current) < hidden(best) || (hidden(current) === hidden(best) && moved(current) < moved(best)))
      best = current;
  }
  return best;
}

function metricDisplayUnit(unit: string | null) {
  return unit === "deg_c" || unit === "°C" || unit === "℃" ? "℃" : (unit ?? "");
}

function metricDisplayValue(value: WeatherValue) {
  const number = value.value_number;
  if (number == null) return value.value_text ?? "—";
  if (
    Number.isFinite(number) &&
    ["deg_c", "°C", "℃", "m/s"].includes(value.unit ?? "")
  ) {
    const compact = number.toLocaleString("ko-KR", {
      maximumFractionDigits: 1,
      useGrouping: false,
    });
    // 작은 비영 값을 0으로 바꾸지 않고, 강수량 등 다른 단위는 원래 정밀도를 유지한다.
    return Number(compact) === 0 && number !== 0 ? String(number) : compact;
  }
  return String(number);
}

function forecastGroups(values: WeatherValue[]) {
  const groups = new Map<string, WeatherValue[]>();
  for (const value of values) {
    const target = value.target_at;
    const group = groups.get(target) ?? [];
    group.push(value);
    groups.set(target, group);
  }
  return [...groups.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .slice(0, 24);
}

type MarkerState = {
  kind: "clear" | "cloud" | "rain" | "snow" | "storm" | "unknown";
  glyph: string;
  label: string;
};

function numericCode(value: WeatherMarkerValue): number | null {
  const candidate =
    value.value_number ?? (value.value_text ? Number(value.value_text) : NaN);
  return Number.isFinite(candidate) ? candidate : null;
}

function classifyProviderCode(
  provider: string,
  value: WeatherMarkerValue,
): MarkerState["kind"] | null {
  const rawText = (value.value_text ?? value.metric_name ?? "")
    .trim()
    .toLocaleLowerCase();
  const code = numericCode(value);
  const source = provider.toLocaleLowerCase();

  if (
    (source === "visual_crossing" && !code) ||
    ((source === "python-kma-api" || source === "kma") && code === null)
  ) {
    if (/thunder|storm|번개|뇌우/.test(rawText)) return "storm";
    if (/snow|sleet|ice|눈|진눈깨비/.test(rawText)) return "snow";
    if (/rain|drizzle|shower|비|소나기/.test(rawText)) return "rain";
    if (/cloud|overcast|fog|안개|구름/.test(rawText)) return "cloud";
    if (/clear|sunny|맑음|쾌청/.test(rawText)) return "clear";
  }
  if (code === null) return null;

  if (source === "openweathermap" || source === "weatherbit") {
    if (code >= 200 && code < 300) return "storm";
    if (code >= 300 && code < 600) return "rain";
    if (code >= 600 && code < 700) return "snow";
    if (code >= 700 && code < 800) return "cloud";
    if (code === 800) return "clear";
    if (code > 800 && code <= 804) return "cloud";
  }
  if (source === "weatherapi") {
    if ([1000].includes(code)) return "clear";
    if ([1003, 1006, 1009, 1030, 1135, 1147].includes(code)) return "cloud";
    if ([1087, 1273, 1276, 1279, 1282].includes(code)) return "storm";
    if (
      [1066, 1114, 1117, 1210, 1214, 1218, 1222, 1225, 1255, 1258].includes(
        code,
      )
    )
      return "snow";
    if (
      (code >= 1063 && code <= 1201) ||
      (code >= 1240 && code <= 1246) ||
      (code >= 1150 && code <= 1168)
    )
      return "rain";
  }
  if (source === "tomorrow_io") {
    if ([1000, 1100].includes(code)) return "clear";
    if ([1001, 1101, 1102, 1002].includes(code)) return "cloud";
    if (code >= 4000 && code <= 4201) return "rain";
    if (code >= 5000 && code <= 5100) return "snow";
    if (code === 8000) return "storm";
  }
  if (source === "accuweather") {
    if ((code >= 1 && code <= 5) || (code >= 30 && code <= 35)) return "clear";
    if ((code >= 6 && code <= 11) || (code >= 36 && code <= 38)) return "cloud";
    if ((code >= 12 && code <= 18) || (code >= 39 && code <= 47)) return "rain";
    if ((code >= 19 && code <= 29) || (code >= 43 && code <= 44)) return "snow";
  }
  if (source === "weatherstack" || source === "wttr_in") {
    if (code === 113) return "clear";
    if ([116, 119, 122].includes(code)) return "cloud";
    if (code >= 176 && code <= 359) return "rain";
    if (code >= 368 && code <= 395) return "snow";
  }
  // KMA/Open-Meteo WMO weather codes.
  if ([95, 96, 99].includes(code)) return "storm";
  if (code >= 71 && code <= 86) return "snow";
  if ((code >= 51 && code <= 67) || (code >= 80 && code <= 82)) return "rain";
  if (code === 0 || code === 1) return "clear";
  if (code >= 2 && code <= 48) return "cloud";
  return null;
}

// 마커 묶음 크기·동시 수·실패 재시도는 lib/weather-marker-queue.ts가 소유한다. 묶음 60곳은
// location_id 반복 query가 proxy request-line 상한 아래에 머물게 하려는 값이다(API 상한 500).

function viewportFromMap(instance: MapLibreMap): MapViewport | null {
  try {
    const bounds = instance.getBounds();
    return {
      west: bounds.getWest(),
      east: bounds.getEast(),
      south: bounds.getSouth(),
      north: bounds.getNorth(),
    };
  } catch {
    return null;
  }
}

function isInViewport(location: Location, viewport: MapViewport) {
  // Korea does not cross the antimeridian, so the ordinary longitude
  // comparison is sufficient and avoids allocating MapLibre bounds for every
  // render.  A small margin prevents markers flickering at the edge while a
  // user pans the map.
  const longitudeMargin = Math.max(
    0.15,
    (viewport.east - viewport.west) * 0.08,
  );
  const latitudeMargin = Math.max(
    0.1,
    (viewport.north - viewport.south) * 0.08,
  );
  return (
    location.longitude >= viewport.west - longitudeMargin &&
    location.longitude <= viewport.east + longitudeMargin &&
    location.latitude >= viewport.south - latitudeMargin &&
    location.latitude <= viewport.north + latitudeMargin
  );
}

function markerValues(summary: WeatherMarkerCompact): WeatherMarkerValue[] {
  // 현재값이 있으면 미래 예보의 강수·온도를 섞지 않는다.
  if (summary.latest.length) return summary.latest;
  const forecast = summary.forecast ?? [];
  const next = Math.min(
    ...forecast.map((row) => Date.parse(row.target_at)).filter(Number.isFinite),
  );
  return forecast.filter((row) => Date.parse(row.target_at) === next);
}

function markerState(
  summary: WeatherMarkerCompact | undefined,
  referenceTime = Date.now(),
): MarkerState {
  if (!summary) return { kind: "unknown", glyph: "·", label: "날씨 정보 없음" };
  // 특보 종류는 현재 날씨가 아니다. 풍랑·강풍 등은 별도 특보 배지로 유지한다.
  const rows = markerValues(summary);
  const codeRows = rows.filter((row) =>
    ["WEATHER_CODE", "weather_code", "SKY", "PTY"].includes(row.metric_key),
  );
  const precipitation = codeRows.find(
    (row) => row.metric_key === "PTY" && (numericCode(row) ?? 0) > 0,
  );
  if (precipitation) {
    const code = numericCode(precipitation);
    const snow = code === 3 || code === 7;
    return {
      kind: snow ? "snow" : "rain",
      glyph: snow ? "❄" : "☂",
      label: snow ? "눈" : "강수",
    };
  }
  for (const codeRow of codeRows.filter((row) => row.metric_key !== "PTY")) {
    const kind = classifyProviderCode(codeRow.provider, codeRow);
    if (kind) {
      const glyph =
        kind === "storm"
          ? "⚡"
          : kind === "snow"
            ? "❄"
            : kind === "rain"
              ? "☂"
              : kind === "clear"
                ? "☀"
                : "☁";
      const label =
        kind === "storm"
          ? "뇌우"
          : kind === "snow"
            ? "눈"
            : kind === "rain"
              ? "비"
              : kind === "clear"
                ? "맑음"
                : "구름";
      return { kind, glyph, label };
    }
  }
  if (summary.latest.length) {
    // 실황 PTY=0은 맑음을 뜻하지 않는다. 현재 시간대 SKY만 보완하고
    // 미래 강수·기온이나 지난 시간의 하늘 상태는 실황에 섞지 않는다.
    const hourStart = Math.floor(referenceTime / 3_600_000) * 3_600_000;
    const sky = (summary.forecast ?? []).filter((row) => {
      const targetTime = Date.parse(row.target_at);
      return row.metric_key === "SKY" && targetTime >= hourStart && targetTime <= referenceTime;
    });
    const forecastState = markerState({ ...summary, latest: [], forecast: sky }, referenceTime);
    if (forecastState.kind === "clear" || forecastState.kind === "cloud") {
      return { ...forecastState, label: `${forecastState.label} · 현재 시간 예보` };
    }
  }
  return { kind: "unknown", glyph: "·", label: "날씨 정보 없음" };
}

/**
 * 상세의 하늘 상태. 실황에는 하늘 상태가 없는 제공처가 있어 지도 카드와 같이 지금 시간의 예보로 채운다.
 * 현재값이 없으면 예보를 쓰지 않는다. 앞으로의 예보가 지금 날씨처럼 보인다.
 */
function detailCondition(locationId: string, rows: WeatherValue[], forecast: WeatherValue[] = []) {
  const state = markerState({ location_id: locationId, latest: rows, forecast: rows.length ? forecast : [], alerts: [], measurement_point: null });
  const unknown = state.kind === "unknown";
  return { ...state, glyph: unknown ? "" : weatherConditionIcon(markerCondition(state.kind)) };
}

/** 카드로 보일 날씨가 없을 때 점이 뜻할 상태. */
function missingDot(summary: WeatherMarkerCompact | undefined, unavailable: "failed" | "missing" | undefined): WeatherMarkerStatus | null {
  if (!summary) return unavailable === "failed" ? "failed" : unavailable === "missing" ? "empty" : "loading";
  return markerTemperature(summary) === null && markerState(summary).kind === "unknown" && !summary.alerts.length ? "empty" : null;
}

const DOT_LABELS: Record<WeatherMarkerStatus, string> = { loading: "날씨를 받는 중", failed: "날씨를 받지 못함", empty: "날씨 정보 없음" };

function markerCondition(kind: MarkerState["kind"]): WeatherCondition {
  if (kind === "clear") return "sunny";
  if (kind === "rain") return "rainy";
  if (kind === "snow") return "snowy";
  if (kind === "storm") return "storm";
  if (kind === "cloud") return "cloudy";
  return "unknown";
}

function markerTemperature(summary: WeatherMarkerCompact | undefined): number | null {
  if (!summary) return null;
  const row = markerValues(summary).find((value) =>
    ["T1H", "TMP", "TEMP", "temperature", "temperature_2m", "temp_c"].includes(
      value.metric_key,
    ),
  );
  if (!row) return null;
  const numeric =
    row.value_number ?? (row.value_text?.trim() ? Number(row.value_text) : NaN);
  return Number.isFinite(numeric) ? numeric : null;
}

const WEATHER_KINDS = [
  { value: "alert", label: "특보", icon: <Bell aria-hidden="true" /> },
  { value: "nowcast", label: "실황", icon: <Cloud aria-hidden="true" /> },
  { value: "ultra_short", label: "초단기", icon: <Timer aria-hidden="true" /> },
  { value: "short", label: "단기", icon: <CalendarDays aria-hidden="true" /> },
  { value: "mid", label: "중기", icon: <CalendarDays aria-hidden="true" /> },
  { value: "observed", label: "관측", icon: <Eye aria-hidden="true" /> },
] satisfies { value: WeatherKind; label: string; icon: React.ReactNode }[];

// 현재 값(관측·실황·특보)을 가진 종류. 예보 종류만 고르면 latest의 지난 예보 대체값을
// '최근 측정값'으로 보이지 않도록 현재 값 조회 자체를 하지 않는다.
const CURRENT_KINDS: WeatherKind[] = ["alert", "nowcast", "observed"];

function includesCurrentKind(kinds: WeatherKind[] | undefined) {
  return !kinds || kinds.some((kind) => CURRENT_KINDS.includes(kind));
}

const DEFAULT_CENTER: [number, number] = [127.8, 36.2];
const NO_LOCATIONS: Location[] = [];
const NO_SUMMARIES: Record<string, WeatherMarkerCompact> = {};
const SELECTED_ZOOM = 7.2;

// 필터 결과를 불러오는 동안(목록이 잠시 빈 동안)은 보던 위치를 이전 목록에서 그대로 쓴다.
// 그래야 선택 ID가 id → 없음 → id로 흔들려 카메라가 되돌아가거나 상세를 다시 부르지 않는다.
function resolveSelection<T extends { location_id: string }>(
  visible: T[],
  selectedId: string,
  filterLoading: boolean,
  held: T[][],
): T | undefined {
  const match = visible.find((location) => location.location_id === selectedId);
  if (match) return match;
  if (filterLoading && selectedId) {
    for (const catalog of held) {
      const kept = catalog.find(
        (location) => location.location_id === selectedId,
      );
      if (kept) return kept;
    }
  }
  return visible[0];
}

/**
 * 필터 조건의 위치 목록. 조건별로 캐시한다([제공처, 종류]의 sourceKey가 query key, 호출 검토 B12).
 * 같은 조건으로 돌아오면 다시 받지 않고, 다른 조건을 받는 동안 이전 조건의 목록은 선택 유지
 * (`heldSourceLocations`)에만 쓴다.
 */
function useSourceCatalog(
  selectedSources: string[] | null,
  kindFilter: WeatherKind[] | undefined,
  selectedKindCount: number,
  needsSourceCatalog: boolean,
) {
  const wanted = needsSourceCatalog && selectedSources?.length !== 0 && selectedKindCount > 0;
  const sourceQuery = useLocationCatalog({
    providers: selectedSources,
    kinds: kindFilter,
    enabled: wanted,
    keepPrevious: true,
  });
  const sourceLocations = sourceQuery.data && !sourceQuery.isPlaceholderData
    ? sourceQuery.data.locations
    : null;
  const sourceError = needsSourceCatalog && sourceQuery.isError
    ? failureText("선택한 소스의 위치를 불러오지 못했습니다. 다시 선택해 주세요.", sourceQuery.error)
    : "";
  return {
    sourceLocations,
    heldSourceLocations: sourceQuery.data?.locations ?? NO_LOCATIONS,
    sourceError,
    sourceLoading: wanted && sourceLocations === null && !sourceError,
  };
}

/** 지도 load 전 화면 범위 추정용 컨테이너 크기(호출 검토 B7). load 뒤에는 관찰하지 않는다. */
function useMapLoadViewport(
  mapReady: boolean,
  initialCamera: { center: [number, number]; zoom: number },
) {
  const mapContainerRef = useRef<HTMLDivElement>(null);
  const [containerSize, setContainerSize] = useState<{ width: number; height: number } | null>(null);
  useEffect(() => {
    const element = mapContainerRef.current;
    if (mapReady || !element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      setContainerSize((previous) =>
        previous?.width === width && previous.height === height ? previous : { width, height });
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [mapReady]);
  const estimatedViewport = useMemo(
    () => containerSize
      ? estimateViewport(initialCamera.center, initialCamera.zoom, containerSize.width, containerSize.height)
      : null,
    [containerSize, initialCamera],
  );
  return { mapContainerRef, estimatedViewport };
}

/**
 * 화면 범위의 마커 값(호출 검토 B6·B8·B12). 요청·재시도는 lib/weather-marker-queue.ts가 하고 여기서는
 * 필터 범위·새로고침 세대와 화면 범위를 큐에 이어 준다.
 */
function useMarkerSummaries({
  mode,
  refreshToken,
  providerFilter,
  kindFilter,
  mapLocations,
  effectiveViewport,
  markerRetryToken,
  priorityId,
}: {
  mode: "map" | "list";
  refreshToken: number;
  providerFilter: string[] | undefined;
  kindFilter: WeatherKind[] | undefined;
  mapLocations: Location[];
  effectiveViewport: MapViewport | null;
  markerRetryToken: number;
  /** 상세에 연 선택 위치. 거리순과 상관없이 첫 묶음으로 보낸다. */
  priorityId: string | null;
}) {
  const [markerError, setMarkerError] = useState("");
  const [unavailable, setUnavailable] = useState<Record<string, "failed" | "missing">>({});
  const markerQueueRef = useRef<MarkerQueue | null>(null);
  const [summaries, setSummaries] = useState<Record<string, WeatherMarkerCompact>>({});
  const summariesRef = useRef<Record<string, WeatherMarkerCompact>>({});
  // 마커 값의 필터 범위(제공처·종류). 새로고침은 범위가 같아 그린 마커를 지우지 않고 다시 받는다.
  const markerScopeRef = useRef("");
  // 이번 새로고침 세대에 이미 받은 위치. 지도↔목록 전환으로 큐를 다시 만들어도 다시 받지 않는다.
  const markerFreshRef = useRef<{ generation: string; ids: Set<string> }>({ generation: "", ids: new Set() });

  useEffect(() => {
    if (mode !== "map") return;
    // 필터 범위가 바뀌면 이전 값을 지운다. 새로고침(refreshToken)은 범위가 같아 그린 마커를 남긴 채
    // 새 세대로 다시 받아 도착한 위치부터 바꾼다.
    const scope = JSON.stringify([providerFilter, kindFilter]);
    if (markerScopeRef.current !== scope) {
      markerScopeRef.current = scope;
      summariesRef.current = {};
      setSummaries({});
    }
    const generation = JSON.stringify([refreshToken, providerFilter, kindFilter]);
    if (markerFreshRef.current.generation !== generation) {
      markerFreshRef.current = { generation, ids: new Set() };
    }
    const queue = createMarkerQueue({
      fetchBatch: (ids, signal) => getCompactMarkers(
        ids,
        signal,
        providerFilter,
        kindFilter ?? WEATHER_KINDS.map((kind) => kind.value),
      ),
      cache: summariesRef,
      fresh: markerFreshRef.current.ids,
      onData: (cache) => setSummaries({ ...cache }),
      onError: setMarkerError,
      onUnavailable: setUnavailable,
    });
    markerQueueRef.current = queue;
    return () => {
      queue.cancel();
      if (markerQueueRef.current === queue) markerQueueRef.current = null;
    };
  }, [mode, refreshToken, providerFilter, kindFilter]);

  // react-doctor-disable-next-line react-doctor/no-event-handler -- 외부 지도 viewport·비동기 카탈로그·재시도를 같은 요청 큐와 동기화한다.
  useEffect(() => {
    const queue = markerQueueRef.current;
    if (!queue || mode !== "map") return;
    // 같은 필터 범위에서는 지도 이동 중인 batch를 이어받는다. 다음 배정만 현재 범위로 좁히고
    // 화면 중심에서 가까운 위치부터 보내되 상세에 연 선택 위치는 맨 앞에 둔다.
    queue.update(
      markerFetchOrder(mapLocations, viewportCenter(effectiveViewport), priorityId),
      markerRetryToken,
    );
  }, [
    mapLocations,
    effectiveViewport,
    mode,
    refreshToken,
    providerFilter,
    kindFilter,
    markerRetryToken,
    priorityId,
  ]);

  // 다른 필터 범위의 값은 쓰지 않는다(범위가 바뀐 첫 렌더는 effect가 비우기 전이다). 같은 범위의
  // 새로고침 중에는 이전 값을 그대로 그린다.
  const current = markerScopeRef.current === JSON.stringify([providerFilter, kindFilter]);
  return { summaries: current ? summaries : NO_SUMMARIES, unavailable, markerError };
}

/** 열린 상세의 제목 아래에 적을 지역. */
function useRegionNote(open: boolean, selected: Location | undefined, locations: Location[], projection: WeatherRegionProjection | null | undefined) {
  return useMemo(() => open && selected ? weatherRegionNote(selected, locations, projection) : null, [open, selected, locations, projection]);
}

function useWeatherMapModel({
  locations,
  regionProjection,
  catalogLoading = false,
  catalogError,
  onRetryCatalog,
}: WeatherMapProps) {
  const map = useRef<MapLibreMap | null>(null);
  const [mapReady, setMapReady] = useState(false);
  const [selectedId, setSelectedId] = useState(locations[0]?.location_id ?? "");
  const [boundaryRequest, setBoundaryRequest] = useState<BoundaryRequest | null>(null);
  const [values, setValues] = useState<WeatherValue[]>([]);
  const [forecast, setForecast] = useState<WeatherValue[]>([]);
  const [query, setQuery] = useState("");
  const [selectedSources, setSelectedSources] = useState<string[] | null>(null);
  const [mode, setMode] = useState<"map" | "list">("map");
  const [loading, setLoading] = useState(false);
  const [forecastLoading, setForecastLoading] = useState(false);
  const [forecastMessage, setForecastMessage] = useState("");
  const [message, setMessage] = useState("");
  const [refreshToken, setRefreshToken] = useState(0);
  const [markerRetryToken, setMarkerRetryToken] = useState(0);
  const [lastRefreshedAt, setLastRefreshedAt] = useState<Date | null>(null);
  const [viewport, setViewport] = useState<MapViewport | null>(null);
  const [sourceOptions, setSourceOptions] = useState<SourceOption[]>([]);
  const [sourceListError, setSourceListError] = useState("");
  const [selectedKinds, setSelectedKinds] = useState<WeatherKind[]>(() =>
    WEATHER_KINDS.map((kind) => kind.value),
  );
  const kindFilter = useMemo(
    () =>
      selectedKinds.length === WEATHER_KINDS.length ? undefined : selectedKinds,
    [selectedKinds],
  );
  const [mapViewport, setMapViewport] = useState<MapViewportReadout | null>(
    null,
  );
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailCollapsed, setDetailCollapsed] = useState(false);
  // 넓은 화면은 지도 위 카드, 좁은 화면은 아래에서 올라오는 시트다(공용 DetailSheet의 기준 폭과 같다).
  const wide = useMediaQuery("(min-width: 64rem)");
  const detailRef = useRef<HTMLElement>(null);
  const closeFocusRef = useRef<HTMLElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const filterTriggerRef = useRef<HTMLButtonElement>(null);
  const providerFilter = selectedSources ?? undefined;
  const needsSourceCatalog =
    selectedSources !== null || kindFilter !== undefined;
  const [datasetLabels, setDatasetLabels] = useState<Map<string, string>>(
    () => new Map(),
  );
  const [providerLabels, setProviderLabels] = useState<Map<string, string>>(
    () => new Map(),
  );

  useEffect(() => {
    getProviders()
      .then((result) => {
        const datasets = new Map<string, string>();
        const providers = new Map<string, string>();
        for (const provider of result.data) {
          providers.set(provider.provider, provider.label);
          for (const dataset of provider.datasets)
            datasets.set(dataset.key, dataset.label);
        }
        setSourceOptions(
          result.data.map((provider) => ({
            value: provider.provider,
            label: provider.label,
          })),
        );
        setDatasetLabels(datasets);
        setProviderLabels(providers);
      })
      .catch((reason: unknown) =>
        setSourceListError(failureText("소스 목록을 불러오지 못했습니다. 페이지를 새로고침해 주세요.", reason)),
      );
  }, []);

  const { sourceLocations, heldSourceLocations, sourceError, sourceLoading } = useSourceCatalog(
    selectedSources, kindFilter, selectedKinds.length, needsSourceCatalog,
  );
  const selectionLoading = weatherSelectionLoading({ needsSourceCatalog, sourceLoading, catalogLoading, query, catalogError, regionProjection });
  const visibleLocations = useMemo(() => {
    const catalog = !needsSourceCatalog
      ? locations
      : selectedSources?.length === 0 || selectedKinds.length === 0
        ? NO_LOCATIONS
        : sourceLocations ?? NO_LOCATIONS;
    const normalized = query.trim().toLocaleLowerCase();
    return normalized
      ? catalog.filter((location) =>
          `${location.name} ${location.location_id} ${location.region_code ?? ""}`
            .toLocaleLowerCase()
            .includes(normalized),
        )
      : catalog;
  }, [
    locations,
    query,
    selectedSources,
    selectedKinds.length,
    sourceLocations,
    needsSourceCatalog,
  ]);
  const selected = resolveSelection(
    visibleLocations,
    selectedId,
    selectionLoading,
    [heldSourceLocations, locations, regionProjection?.items.map(row => row.location) ?? []],
  );
  const selectedLocationId = selected?.location_id;
  // VWorldMapView treats a changed center/zoom prop as an explicit recenter
  // request.  Give it only the first camera and let the selection effect below
  // be the single recenter path, so a filter-driven fallback selection or a new
  // catalog object for the same location never moves the user's camera.
  const [initialCamera] = useState(() =>
    locations[0]
      ? {
          center: [locations[0].longitude, locations[0].latitude] as [
            number,
            number,
          ],
          zoom: SELECTED_ZOOM,
        }
      : { center: DEFAULT_CENTER, zoom: 6 },
  );
  // 카탈로그 도착 전의 기본 카메라였으면 첫 선택 이동에서 확대도 함께 한다(이전 zoom prop 동작).
  const zoomOnFirstMoveRef = useRef(initialCamera.zoom < SELECTED_ZOOM);
  const automaticSelectionRef = useRef<string | null>(null);
  const selectedPositionRef = useRef<[number, number] | null>(null);
  // 지도 load 전에는 첫 카메라와 컨테이너 크기로 범위를 추정해 마커 요청을 타일 load와 함께
  // 시작한다(호출 검토 B7). load 뒤에는 실제 범위(viewport)만 쓴다.
  const { mapContainerRef, estimatedViewport } = useMapLoadViewport(mapReady, initialCamera);
  const effectiveViewport = viewport ?? (mapReady ? null : estimatedViewport);
  const regionLevel = weatherRegionLevel(mapViewport?.zoom ?? initialCamera.zoom);
  const markerBoundaryLevel = boundaryLevel(mapViewport?.zoom ?? initialCamera.zoom);
  // 전역 대표는 전체 목록 대기/실패 중·무필터 저배율에만 사용한다.
  // 종류·제공처·검색 또는 전체 목록 완료 뒤에는 기존 집합의 대표를 그대로 고른다.
  const initialProjection = useMemo(() => (catalogLoading || Boolean(catalogError)) && !needsSourceCatalog && !query.trim() ? regionProjection : null,
    [catalogLoading, catalogError, needsSourceCatalog, query, regionProjection]);
  const regional = useMemo(() => weatherRepresentatives(visibleLocations, regionLevel === "sido" ? 7 : regionLevel === "sigungu" ? 9 : 12, initialProjection),
    [initialProjection, visibleLocations, regionLevel]);
  const regionNote = useRegionNote(detailOpen, selected, visibleLocations, initialProjection);
  const mapLocations = useMemo(() => {
    if (!effectiveViewport) return selected ? [selected] : [];
    const candidates = weatherRegionLevel(
      mapViewport?.zoom ?? initialCamera.zoom,
    )
      ? regional.map((r) => r.location)
      : visibleLocations;
    const inViewport = candidates.filter((location) =>
      isInViewport(location, effectiveViewport),
    );
    if (
      !selected ||
      inViewport.some(
        (location) => location.location_id === selected.location_id,
      )
    ) {
      return inViewport;
    }
    return [selected, ...inViewport];
  }, [
    selected,
    effectiveViewport,
    visibleLocations,
    regional,
    mapViewport?.zoom,
    initialCamera.zoom,
  ]);
  const { summaries, unavailable, markerError } = useMarkerSummaries({
    mode, refreshToken, providerFilter, kindFilter, mapLocations, effectiveViewport, markerRetryToken,
    priorityId: selected?.location_id ?? null,
  });
  // 상세·제공처 상태만 바뀐 렌더는 동일한 GeoJSON을 다시 만들지 않는다.
  const markers = useMemo(
    () =>
      mapLocations
        .filter(
          (location) =>
            !regionLevel ||
            (!wide && detailOpen && location.location_id === selectedId) ||
            regional.some(
              (r) => r.location.location_id === location.location_id,
            ),
        )
        .map((location) => {
          const summary = summaries[location.location_id];
          const state = markerState(summary);
          const notices = weatherNotices(summary, location, kindFilter);
          const notice = notices[0];
          const count = Math.max(summary?.alert_context?.total_count ?? 0, summary?.alerts.length ?? 0);
          const alertLabel = notice
            ? [count ? `특보 ${count}건` : "", notice.title, notice.status, notice.issued].filter(Boolean).join(" · ")
            : "";
          const isSelected = location.location_id === selectedId;
          const missing = missingDot(summary, unavailable[location.location_id]);
          // 고른 곳은 카드로 두고, 시트를 연 동안 다른 지역은 점으로 줄여 지도를 비운다.
          const dot = isSelected && detailOpen ? null : !wide && detailOpen ? "reduced" as const : notice ? null : missing;
          const region = regionLevel
            ? regional.find((r) => r.location.location_id === location.location_id)?.label
            : undefined;
          return {
            id: location.location_id,
            lngLat: [location.longitude, location.latitude] as [number, number],
            temperature: markerTemperature(summary),
            condition: markerCondition(state.kind),
            alertCount: notice && count > 1 ? count : 0,
            notice,
            selected: isSelected,
            dot,
            status: dot ? null : missing,
            ariaLabel: `${location.name}: ${missing ? DOT_LABELS[missing] : state.label} 날씨 보기${alertLabel ? ` · ${alertLabel}` : ""}`,
            regionLabel: regionLevel
              ? region === undefined ? location.name
                : regionLevel === "sigungu" ? region.slice(region.indexOf(" ") + 1) : region
              : undefined,
            title: regionLevel
              && region ? `${region} · 대표 지점 ${location.name}`
              : location.name,
            onClick: () => {
              setSelectedId(location.location_id);
              setBoundaryRequest({ latitude: location.latitude, longitude: location.longitude, level: markerBoundaryLevel });
              setDetailCollapsed(!wide);
              setDetailOpen(true);
              requestAnimationFrame(() => detailRef.current?.focus());
            },
          };
        }),
    [
      mapLocations,
      selectedId,
      summaries,
      unavailable,
      wide,
      detailOpen,
      regionLevel,
      regional,
      markerBoundaryLevel,
      kindFilter,
    ],
  );
  useEffect(() => {
    const instance = map.current;
    if (
      !mapReady ||
      !instance ||
      mode !== "map" ||
      !markers.length
    )
      return;
    const root = instance.getContainer();
    let frame = 0;
    const position = () => {
      frame = 0;
      const bounds = root.getBoundingClientRect();
      if (!bounds.width || !bounds.height) return;
      // portal 자식이 사라진 뒤 MapLibre host가 정리되기 전의 빈 마커는 측정하지 않는다.
      const entries = [
        ...root.querySelectorAll<HTMLElement>(regionLevel ? ".weather-region-marker" : ".weather-point-marker"),
      ].flatMap((host) => {
        const button = host.querySelector<HTMLElement>(
          ".vworld-weather-marker-button",
        );
        return button ? [{ host, button }] : [];
      });
      const fixed = entries.map(({ host }) => host.classList.contains("weather-marker-dot"));
      // 점은 제자리에 두고 카드만 배치한다. 앞 배치에서 점이 된 카드는 카드 크기로 다시 잰다.
      for (const { host } of entries) delete host.dataset.regionDot;
      const cards = entries.map(({ host, button }) => {
        const anchor = host.getBoundingClientRect();
        return {
          left: anchor.left - bounds.left,
          top: anchor.top - bounds.top,
          width: button.offsetWidth,
          height: button.offsetHeight,
          // 고른 곳은 늘 카드로 두고, 다른 지역은 긴 선으로 잇지 않게 가까운 자리에만 둔다.
          reach: regionLevel && !host.classList.contains("selected") ? 60 : undefined,
        };
      });
      if (cards.some((card) => !card.width || !card.height)) return;
      const controls =
        root
          .closest(".weather-region-stage")
          ?.querySelectorAll<HTMLElement>(
            ".kt-map-detail, [data-slot=basemap-picker], .kt-map-stage-summary, .maplibregl-ctrl-top-right, .maplibregl-ctrl-bottom-right",
          ) ?? [];
      // 줌 11에서 단독 지점과 함께 표시되는 묶음 버튼의 실제 클릭 영역도 비워 둔다.
      const clusters = regionLevel ? [] : root.querySelectorAll<HTMLElement>(".vworld-weather-cluster");
      const reserved = [...controls, ...clusters]
        .map((control) => {
          const rect = control.getBoundingClientRect();
          return {
            left: rect.left - bounds.left,
            top: rect.top - bounds.top,
            width: rect.width,
            height: rect.height,
          };
        })
        .filter((rect) => rect.width && rect.height);
      const offsets = layoutWeatherRegionCards(
        cards.filter((_, index) => !fixed[index]),
        bounds.width,
        bounds.height,
        reserved,
        !regionLevel,
      );
      let next = 0;
      const dots: { button: HTMLElement; left: number; top: number }[] = [];
      entries.forEach(({ host, button }, index) => {
        const { x, y, placed } = fixed[index] ? { x: 0, y: 0, placed: false } : offsets[next++];
        // 가까이 놓을 자리가 없는 카드는 점으로 둔다. 확대하면 카드가 된다.
        if (!placed && !host.classList.contains("selected")) {
          host.dataset.regionDot = "true";
          dots.push({ button, left: cards[index].left, top: cards[index].top });
        }
        host.style.setProperty("--weather-region-x", `${x}px`);
        host.style.setProperty("--weather-region-y", `${y}px`);
        const line = host.querySelector(".weather-region-link line");
        line?.setAttribute("x2", String(x));
        line?.setAttribute("y2", String(y));
      });
      // 누르는 자리는 사방 22px(44px)까지 넓힌다. 가까운 이웃과는 두 점의 가운데에서 나눠 겹치지 않게 하고,
      // 이웃이 없는 쪽은 그대로 두어 붙어 있는 점도 누를 자리가 남는다.
      for (const dot of dots) {
        const reach = { left: 22, right: 22, top: 22, bottom: 22 };
        for (const other of dots) {
          if (other === dot) continue;
          const dx = other.left - dot.left;
          const dy = other.top - dot.top;
          const side = Math.abs(dx) >= Math.abs(dy) ? (dx > 0 ? "right" : "left") : (dy > 0 ? "bottom" : "top");
          reach[side] = Math.min(reach[side], Math.max(Math.abs(dx), Math.abs(dy)) / 2);
        }
        for (const [side, size] of Object.entries(reach)) dot.button.style.setProperty(`--weather-dot-${side}`, `${size}px`);
      }
    };
    const schedule = () => {
      if (!frame) frame = requestAnimationFrame(position);
    };
    const observer = new MutationObserver(schedule);
    observer.observe(root, { childList: true, subtree: true });
    const resize = new ResizeObserver(schedule);
    resize.observe(root);
    root
      .closest(".weather-region-stage")
      ?.querySelectorAll<HTMLElement>(
        ".kt-map-detail, .kt-map-stage-summary",
      )
      .forEach((control) => resize.observe(control));
    instance.on("resize", schedule);
    schedule();
    return () => {
      observer.disconnect();
      resize.disconnect();
      instance.off("resize", schedule);
      cancelAnimationFrame(frame);
    };
  }, [mapReady, mode, regionLevel, markers, mapViewport, detailOpen]);
  const selectedSummary = selected ? summaries[selected.location_id] : undefined;
  const groupedForecast = useMemo(() => forecastGroups(forecast), [forecast]);
  const latestCollectedAt = useMemo(() => {
    const timestamps = values
      .map((value) => Date.parse(value.collected_at))
      .filter((timestamp) => Number.isFinite(timestamp));
    return timestamps.length ? new Date(Math.max(...timestamps)) : null;
  }, [values]);
  const isFresh =
    latestCollectedAt !== null &&
    Date.now() - latestCollectedAt.getTime() <= 2 * 60 * 60 * 1000;

  function closeDetail() {
    setDetailCollapsed(false);
    setDetailOpen(false);
    const target = searchRef.current?.getClientRects().length
      ? searchRef.current
      : filterTriggerRef.current?.getClientRects().length
        ? filterTriggerRef.current
        : map.current?.getCanvas();
    closeFocusRef.current = target ?? null;
    target?.focus({ preventScroll: true });
  }

  useEffect(() => {
    // 필터 결과를 불러오는 동안의 빈 목록은 선택·상세를 지우지 않는다.
    if (selectionLoading) return;
    if (!visibleLocations.length) {
      // react-doctor-disable-next-line react-doctor/no-adjust-state-on-prop-change -- 완료된 외부 카탈로그의 선택을 조정하며 로딩 중 선택은 유지한다.
      if (selectedId) setSelectedId("");
      // react-doctor-disable-next-line react-doctor/no-adjust-state-on-prop-change -- 완료된 카탈로그에서 제거된 선택의 상세만 닫는다.
      setDetailOpen(false);
      return;
    }
    if (
      !visibleLocations.some((location) => location.location_id === selectedId)
    ) {
      // 보던 위치가 필터에서 빠지면 대체 위치를 고르되 상세는 닫고 카메라는 그대로 둔다.
      // 대표 지도로 먼저 탐색한 경우 전체 목록 도착만으로 카메라를 되돌리지 않는다.
      automaticSelectionRef.current = selectedId || regionProjection?.ready
        ? visibleLocations[0].location_id
        : null;
      setSelectedId(visibleLocations[0].location_id);
      // react-doctor-disable-next-line react-doctor/no-adjust-state-on-prop-change -- 완료된 카탈로그에서 제거된 선택의 상세만 닫는다.
      setDetailOpen(false);
    }
  }, [selectionLoading, selectedId, visibleLocations, regionProjection?.ready]);

  useEffect(() => {
    selectedPositionRef.current = selected
      ? [selected.longitude, selected.latitude]
      : null;
  });

  useEffect(() => {
    // 위치 ID가 바뀔 때만 옮긴다. 같은 위치의 새 catalog 객체에는 반응하지 않는다.
    const automatic = automaticSelectionRef.current === selectedLocationId;
    automaticSelectionRef.current = null;
    const position = selectedPositionRef.current;
    if (automatic || !map.current || !mapReady || !position) return;
    const zoom = zoomOnFirstMoveRef.current ? { zoom: SELECTED_ZOOM } : {};
    zoomOnFirstMoveRef.current = false;
    map.current.easeTo({ center: position, duration: 500, ...zoom, offset: sheetOffset(map.current.getContainer()) });
  }, [mapReady, selectedLocationId]);

  function syncViewport(instance: MapLibreMap) {
    const center = instance.getCenter();
    setMapViewport({
      longitude: center.lng,
      latitude: center.lat,
      zoom: instance.getZoom(),
    });
    const next = viewportFromMap(instance);
    if (!next) return;
    setViewport((previous) => {
      if (
        previous &&
        Math.abs(previous.west - next.west) < 0.00001 &&
        Math.abs(previous.east - next.east) < 0.00001 &&
        Math.abs(previous.south - next.south) < 0.00001 &&
        Math.abs(previous.north - next.north) < 0.00001
      ) {
        return previous;
      }
      return next;
    });
  }

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    // 위치가 바뀌면 이전 값·오류와 진행 중 요청을 함께 격리한다.
    setValues([]);
    setForecast([]);
    setMessage("");
    setForecastMessage("");
    setLastRefreshedAt(null);
    const current = includesCurrentKind(kindFilter);
    setLoading(detailOpen && Boolean(selectedLocationId) && current);
    setForecastLoading(detailOpen && Boolean(selectedLocationId));
    if (!detailOpen || !selectedLocationId) return () => controller.abort();

    if (!current) {
      // 예보 종류만 고르면 latest가 지난 예보를 대신 돌려준다. 측정값으로 보이지 않는다.
      setMessage("선택한 종류에는 현재 값이 없습니다.");
    } else {
      void getLatest(
        selectedLocationId,
        200,
        signal,
        providerFilter,
        kindFilter,
      )
        .then((latest) => {
          if (signal.aborted) return;
          setValues(latest.data);
          setLastRefreshedAt(new Date());
          if (!latest.data.length)
            setMessage("아직 수집된 최신 값이 없습니다.");
        })
        .catch((reason: unknown) => {
          if (!signal.aborted)
            setMessage(errorText(reason, "날씨를 불러오지 못했습니다."));
        })
        .finally(() => {
          if (!signal.aborted) setLoading(false);
        });
    }
    // 예보가 늦거나 실패해도 먼저 도착한 현재 날씨는 즉시 표시한다.
    // 화면이 그리는 구간(다음 24칸·내일 낮/밤)만 받는다. 열린 구간+1000행 상한은 밀집 위치에서
    // 내일 밤 전에 잘리고, 희소 위치에서는 쓰지 않는 사흘치를 보냈다.
    void getForecast(
      selectedLocationId,
      forecastWindowStart(),
      forecastWindowEnd(),
      FORECAST_DETAIL_LIMIT,
      signal,
      providerFilter,
      kindFilter,
    )
      .then((next) => {
        if (signal.aborted) return;
        setForecast(next.data);
        // 상한에 닿으면 구간 끝(내일 밤)이 잘린다. 화면을 바꾸지 않고 진단만 남긴다.
        if (next.data.length >= FORECAST_DETAIL_LIMIT) {
          console.warn(
            "forecast detail truncated",
            FORECAST_DETAIL_LIMIT,
            selectedLocationId,
          );
        }
      })
      .catch((reason: unknown) => {
        if (!signal.aborted)
          setForecastMessage(errorText(reason, "예보를 불러오지 못했습니다."));
      })
      .finally(() => {
        if (!signal.aborted) setForecastLoading(false);
      });
    return () => controller.abort();
  }, [
    detailOpen,
    refreshToken,
    selectedLocationId,
    providerFilter,
    kindFilter,
  ]);

  // 탭 전환으로 다시 보인 지도는 다음 frame에 크기를 다시 잰다(common `scheduleMapResize`).
  useEffect(() => {
    if (mode !== "map") return;
    return scheduleMapResize(map.current);
  }, [mode]);

  return {
    wide,
    closeFocusRef,
    boundaryRequest,
    setBoundaryRequest,
    locations,
    catalogLoading,
    catalogError,
    onRetryCatalog,
    map,
    mapContainerRef,
    setMapReady,
    selectedId,
    setSelectedId,
    values,
    forecast,
    query,
    setQuery,
    selectedSources,
    setSelectedSources,
    mode,
    setMode,
    loading,
    forecastLoading,
    forecastMessage,
    message,
    markerError,
    setRefreshToken,
    setMarkerRetryToken,
    lastRefreshedAt,
    viewport,
    sourceOptions,
    sourceError,
    sourceListError,
    selectedKinds,
    setSelectedKinds,
    kindFilter,
    mapViewport,
    detailOpen,
    setDetailOpen,
    detailCollapsed,
    regionNote,
    setDetailCollapsed,
    detailRef,
    searchRef,
    filterTriggerRef,
    datasetLabels,
    providerLabels,
    sourceLoading,
    visibleLocations,
    selected,
    initialCamera,
    mapLocations,
    regionLevel,
    regional,
    markers,
    selectedSummary,
    groupedForecast,
    latestCollectedAt,
    isFresh,
    closeDetail,
    syncViewport,
  };
}

type WeatherMapModel = ReturnType<typeof useWeatherMapModel>;

function catalogNoticeText(model: WeatherMapModel) {
  if (model.catalogLoading) return "위치 카탈로그를 불러오는 중…";
  if (model.catalogError) return model.catalogError;
  if (model.sourceLoading || model.sourceError) return "";
  if (!model.locations.length && !model.visibleLocations.length)
    return "활성화된 위치가 없습니다.";
  return !model.visibleLocations.length ? "검색 결과가 없습니다." : "";
}

function WeatherMapNotice({ model, inDetail = false }: { model: WeatherMapModel; inDetail?: boolean }) {
  const detailVisible = model.mode === "map" && model.detailOpen && Boolean(model.selected) && !model.detailCollapsed;
  if (inDetail !== detailVisible) return null;
  return <>
    <WeatherDataNotice model={model} />
  </>;
}

function WeatherDataNotice({ model }: { model: WeatherMapModel }) {
  const {
    mode,
    mapLocations,
    markerError,
    catalogError,
    sourceError,
    sourceListError,
    catalogLoading,
    sourceLoading,
    onRetryCatalog,
    setMarkerRetryToken,
  } = model;
  const visibleMarkerError =
    mode === "map" && mapLocations.length > 0 ? markerError : "";
  const errors = [
    catalogError,
    sourceError,
    sourceListError,
    visibleMarkerError,
  ].filter(Boolean);
  const messages = [
    catalogNoticeText(model),
    sourceError,
    sourceListError,
    visibleMarkerError,
    !catalogLoading && sourceLoading ? "선택 조건의 위치 조회 중…" : "",
  ].filter(Boolean);
  if (!messages.length) return null;
  return (
    <div
      className="weather-map-notice"
      role={errors.length ? "alert" : "status"}
      aria-live="polite"
    >
      {messages.map((text) => (
        <ErrorText key={text}>{text}</ErrorText>
      ))}
      {catalogError && onRetryCatalog ? (
        <Button type="button" variant="outline" size="sm" onClick={onRetryCatalog}>
          다시 시도
        </Button>
      ) : null}
      {visibleMarkerError ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => setMarkerRetryToken((value) => value + 1)}
        >
          날씨 다시 조회
        </Button>
      ) : null}
    </div>
  );
}

function WeatherSourceInfo({ model }: { model: WeatherMapModel }) {
  const { selected, lastRefreshedAt, values, providerLabels, datasetLabels } =
    model;
  if (!selected) return null;
  const sources = Array.from(
    new Map(
      values.map((value) => [`${value.provider}/${value.dataset_key}`, value]),
    ).values(),
  );
  return (
    <div className="flex flex-col gap-3">
      <DetailList
        layout="inline"
        items={[
          { label: "위치 ID", value: selected.location_id, mono: true },
          {
            label: "좌표",
            value: `${selected.latitude.toFixed(4)}, ${selected.longitude.toFixed(4)}`,
            mono: true,
          },
          ...(lastRefreshedAt
            ? [{ label: "조회 시각", value: lastRefreshedAt.toLocaleString("ko-KR") }]
            : []),
        ]}
      />
      {values.length ? (
        <div className="flex flex-col gap-2">
          <span className="text-2xs font-medium text-text-secondary">
            최근 측정값 출처
          </span>
          <div className="flex flex-wrap gap-1">
            {sources.map((value) => (
              <Badge
                key={`${value.provider}/${value.dataset_key}`}
                variant="outline"
              >
                {providerLabels.get(value.provider) ?? value.provider} ·{" "}
                {datasetLabels.get(value.dataset_key) ?? value.dataset_key}
              </Badge>
            ))}
          </div>
          <details className="group/details">
            <summary className="inline-flex h-control-sm cursor-pointer list-none items-center rounded-control text-xs font-medium text-text-secondary select-none hover:text-text-primary focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus [&::-webkit-details-marker]:hidden">
              측정값별 원본 키
            </summary>
            {/* DetailList는 label을 key로 쓰는데 측정 이름은 제공처마다 겹칠 수 있어 value_id 키의 dl을 유지한다. */}
            <dl className="info-metadata">
              {values.map((value) => (
                <div key={value.value_id}>
                  <dt>{value.metric_name ?? value.metric_key}</dt>
                  <dd>{value.source_record_key || "원본 키 없음"}</dd>
                </div>
              ))}
            </dl>
          </details>
        </div>
      ) : null}
    </div>
  );
}

function WeatherMeasurements({ model }: { model: WeatherMapModel }) {
  const { values, datasetLabels } = model;
  return (
    <details className="inspector-section weather-source-details">
      <summary>측정 자료 {values.length}개 · 출처 보기</summary>
      <div className="metric-rows">
        {values.slice(0, 8).map((value) => (
          <div key={value.value_id}>
            <span>
              <strong>{value.metric_name ?? value.metric_key}</strong>
              <small>
                {datasetLabels.get(value.dataset_key) ?? value.dataset_key}
              </small>
            </span>
            <b>
              {metricDisplayValue(value)}{" "}
              <small>{metricDisplayUnit(value.unit)}</small>
            </b>
          </div>
        ))}
        {!values.length ? (
          <div className="empty">표시할 측정값이 없습니다.</div>
        ) : null}
      </div>
    </details>
  );
}

function WeatherMeasurementPoint({ model }: { model: WeatherMapModel }) {
  const point = model.selectedSummary?.measurement_point;
  if (!point) return null;
  return (
    <div className="measurement-point">
      <span className="section-label">측정 지점</span>
      <Button
        type="button"
        variant="link"
        size="sm"
        disabled={!Number.isFinite(point.longitude) || !Number.isFinite(point.latitude)
          || Math.abs(point.longitude) > 180 || Math.abs(point.latitude) > 90}
        onClick={() => { model.setBoundaryRequest(null); model.map.current?.easeTo({
          center: [point.longitude, point.latitude],
          zoom: Math.max(model.map.current?.getZoom() ?? 0, 13),
          duration: 500,
        }); }}
      >{point.station_name} 위치로 이동</Button>
      <small>
        {point.address ?? ""} · {point.distance_km.toFixed(1)}km
      </small>
    </div>
  );
}

/** 조회 중 자리표시. 텍스트는 상태 안내로 남기고 본문 높이는 Skeleton이 채운다. */
function WeatherLoading({ label }: { label: string }) {
  return (
    <div
      aria-busy="true"
      aria-live="polite"
      className="flex flex-col gap-2"
      role="status"
    >
      <p className="text-xs text-text-secondary">{label}</p>
      <Skeleton className="h-16 w-full" />
    </div>
  );
}

/** 불러오지 못한 칸. 요청 번호는 문구와 나눠 복사 단추와 함께 보인다. */
function FailureState({ text }: { text: string }) {
  const { message, requestId } = splitRequestId(text);
  return <EmptyState title={message} description={requestId ? <RequestIdNote id={requestId} /> : undefined} size="sm" />;
}

function omittedAlerts(summary?: WeatherMarkerCompact) {
  return summary?.alert_context?.truncated ? summary.alert_context.total_count - summary.alerts.length : 0;
}

function WeatherCurrentInfo({ model, sheet = false }: { model: WeatherMapModel; sheet?: boolean }) {
  const {
    values,
    forecast,
    loading,
    forecastLoading,
    forecastMessage,
    message,
    kindFilter,
    selected,
    selectedSummary,
    latestCollectedAt,
    isFresh,
  } = model;
  if (!selected) return null;
  return (
    <>
      {!sheet && includesCurrentKind(kindFilter) ? (
        <div className="inspector-freshness weather-current-status flex flex-wrap items-center gap-2">
          <Badge variant={isFresh ? "success" : "warning"}>
            {isFresh ? "최신" : "오래됨"}
          </Badge>
          <small>
            {latestCollectedAt
              ? `수집 ${latestCollectedAt.toLocaleString("ko-KR")}`
              : "수집 시각 없음"}
          </small>
        </div>
      ) : null}
      {loading ? <WeatherLoading label="날씨 조회 중…" /> : null}
      {!sheet && message ? (
        <div role="status">
          <FailureState text={message} />
        </div>
      ) : null}
      {!sheet && <WeatherNotices notices={weatherNotices(selectedSummary, selected, kindFilter)}
        omitted={omittedAlerts(selectedSummary)} />}
      {!loading ? (
        <>
          <WeatherDetails
            values={values}
            outlook={forecast}
            outlookPending={forecastLoading}
            outlookMessage={splitRequestId(forecastMessage).message}
            condition={(rows) =>
              detailCondition(selected.location_id, rows, rows === values ? forecast : [])
            }
          />
        </>
      ) : null}
    </>
  );
}

function WeatherForecastSection({ model }: { model: WeatherMapModel }) {
  const { forecast, forecastLoading, forecastMessage, selected, groupedForecast } = model;
  if (!selected) return null;
  return (
    <div className="inspector-section forecast-section">
      {forecastLoading ? (
        <WeatherLoading label="예보 조회 중…" />
      ) : forecastMessage ? (
        <div role="status">
          <FailureState text={forecastMessage} />
        </div>
      ) : groupedForecast.length ? (
        <WeatherDetails
          values={[]}
          forecast={forecast}
          condition={(rows) =>
            detailCondition(selected.location_id, rows)
          }
        />
      ) : (
        <EmptyState title="예보 데이터가 없습니다." size="sm" />
      )}
    </div>
  );
}

/** 좁은 화면의 상세. 값과 동작은 지도 카드와 같고 자리만 다르다. */
function WeatherSheetInspector({ model }: { model: WeatherMapModel }) {
  const { selected, selectedSummary, values, forecast, map } = model;
  if (!selected) return null;

  return (
    <WeatherSheet
      id={selected.location_id}
      name={selected.name}
      region={model.regionNote}
      values={values}
      forecast={forecast}
      loading={model.loading}
      forecastLoading={model.forecastLoading}
      failure={model.message ? <div role="status"><FailureState text={model.message} /></div> : null}
      forecastFailure={model.forecastMessage ? <div role="status"><FailureState text={model.forecastMessage} /></div> : null}
      notices={weatherNotices(selectedSummary, selected, model.kindFilter)}
      omittedAlerts={omittedAlerts(selectedSummary)}
      collectedAt={model.latestCollectedAt}
      fresh={model.isFresh}
      condition={(rows) => {
        const state = detailCondition(selected.location_id, rows, rows === values ? forecast : []);
        return { icon: state.glyph, label: state.kind === "unknown" ? "" : state.label.split(" · ")[0] };
      }}
      expanded={!model.detailCollapsed}
      onExpandedChange={(expanded) => model.setDetailCollapsed(!expanded)}
      onClose={model.closeDetail}
      onRefresh={() => model.setRefreshToken((value) => value + 1)}
      onLocate={() => {
        // 펼친 시트가 지도를 덮고 있어 접은 뒤 보이는 자리의 가운데로 옮긴다.
        model.setDetailCollapsed(true);
        model.setBoundaryRequest(null);
        const instance = map.current;
        instance?.easeTo({ center: [selected.longitude, selected.latitude], zoom: 13, duration: 500, offset: sheetOffset(instance.getContainer()) });
      }}
      sheetRef={model.detailRef}
      finalFocus={model.closeFocusRef}
      info={
        <HelpTip contentClassName="max-h-[min(70dvh,32rem)] overflow-y-auto overscroll-contain" label="위치·데이터 출처" variant="info">
          <WeatherMeasurementPoint model={model} />
          <WeatherSourceInfo model={model} />
        </HelpTip>
      }
    >
      <div className="flex flex-col gap-3">
        <WeatherMapNotice model={model} inDetail />
        <WeatherCurrentInfo model={model} sheet />
        <WeatherForecastSection model={model} />
        {!model.loading ? <WeatherMeasurements model={model} /> : null}
      </div>
    </WeatherSheet>
  );
}

function WeatherInspector({ model }: { model: WeatherMapModel }) {
  const {
    detailOpen,
    detailRef,
    selected,
    closeDetail,
  } = model;
  if (!selected || !detailOpen) return null;
  if (!model.wide) return <WeatherSheetInspector model={model} />;
  return (
    <MapDetailOverlay
      key={selected.location_id}
      ref={detailRef}
      className="weather-inspector"
      aria-label="선택한 위치 상세"
      onDismiss={closeDetail}
      collapsible
      collapsed={model.detailCollapsed}
      onCollapsedChange={model.setDetailCollapsed}
      header={
        <div className="inspector-heading flex min-w-0 items-start justify-between gap-2">
          <div className="flex min-w-0 flex-col gap-0.5">
            <span className="text-2xs font-medium text-text-secondary">
              선택한 위치
            </span>
            <div className="inspector-title flex min-w-0 items-center gap-1">
              <h2 className="text-md leading-snug font-semibold text-text-primary">
                {selected.name}
              </h2>
              {/* 원본 목록(측정값별 원본 키)이 길어도 팝오버 안에서 스크롤한다. */}
              <HelpTip
                contentClassName="max-h-[min(70dvh,32rem)] overflow-y-auto overscroll-contain"
                label="위치·데이터 출처"
                variant="info"
              >
                <WeatherMeasurementPoint model={model} />
                <WeatherSourceInfo model={model} />
              </HelpTip>
            </div>
            {model.regionNote ? <span className="text-xs text-text-secondary">{model.regionNote}</span> : null}
          </div>
          <div className="inspector-actions inspector-header-actions flex shrink-0 items-center gap-1">
            <RefreshButton
              iconOnly
              label="날씨 새로고침"
              busy={model.loading || model.forecastLoading}
              onClick={() => model.setRefreshToken((value) => value + 1)}
            />
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              aria-label="지도에서 위치로 이동"
              title="지도에서 위치로 이동"
              onClick={() => {
                model.setBoundaryRequest(null);
                model.map.current?.easeTo({
                  center: [selected.longitude, selected.latitude],
                  zoom: 13,
                  duration: 500,
                });
              }}
            >
              <Crosshair aria-hidden="true" />
            </Button>
          </div>
        </div>
      }
    >
      <div className="flex flex-col gap-3 p-3">
        <WeatherMapNotice model={model} inDetail />
        <WeatherCurrentInfo model={model} />
        <WeatherForecastSection model={model} />
        {!model.loading ? <WeatherMeasurements model={model} /> : null}
      </div>
    </MapDetailOverlay>
  );
}

function weatherFilterLabel(
  selectedKinds: WeatherKind[],
  selectedSources: string[] | null,
  providerLabels: Map<string, string>,
  query: string,
) {
  return [
    "지도 필터",
    selectedKinds.length === WEATHER_KINDS.length
      ? null
      : selectedKinds.length === 1
        ? WEATHER_KINDS.find((kind) => kind.value === selectedKinds[0])?.label
        : `종류 ${selectedKinds.length}개`,
    selectedSources === null
      ? null
      : selectedSources.length === 1
        ? (providerLabels.get(selectedSources[0]) ?? selectedSources[0])
        : `출처 ${selectedSources.length}개`,
    query.trim() ? "검색 적용" : null,
  ]
    .filter(Boolean)
    .join(" · ");
}

export function WeatherMap(props: WeatherMapProps) {
  const model = useWeatherMapModel(props);
  const {
    wide,
    boundaryRequest,
    setBoundaryRequest,
    map,
    mapContainerRef,
    setMapReady,
    selectedId,
    setSelectedId,
    query,
    setQuery,
    selectedSources,
    setSelectedSources,
    mode,
    setMode,
    sourceOptions,
    selectedKinds,
    setSelectedKinds,
    mapViewport,
    setDetailOpen,
    setDetailCollapsed,
    detailRef,
    searchRef,
    filterTriggerRef,
    providerLabels,
    visibleLocations,
    initialCamera,
    mapLocations,
    regionLevel,
    regional,
    markers,
    syncViewport,
  } = model;
  // 같은 ID의 좌표가 카탈로그 갱신으로 바뀌면 이전 위치의 도형을 새 날씨와 섞지 않는다.
  const displayedBoundary = boundaryForSelection(boundaryRequest, model.selected, model.detailOpen, mode);
  const filterLabel = weatherFilterLabel(
    selectedKinds,
    selectedSources,
    providerLabels,
    query,
  );
  const mapNotice = <WeatherMapNotice model={model} />;
  const detailPanel = <WeatherInspector model={model} />;
  return (
    <MapWorkspace
      expandable
      className="weather-workbench"
      role="region"
      aria-label="지도 기반 날씨 조회"
    >
      <MapFilterPanel label={filterLabel} triggerRef={filterTriggerRef}>
        <MapFilterBar>
          <MapKindFilter
            options={WEATHER_KINDS}
            value={selectedKinds}
            onToggle={(value) => {
              const kind = value as WeatherKind;
              setSelectedKinds((previous) =>
                previous.includes(kind)
                  ? previous.filter((item) => item !== kind)
                  : [...previous, kind],
              );
              setDetailOpen(false);
            }}
          />
          <MapSearchFields
            searchId="weather-location-search"
            sourceId="weather-source-filter"
            searchRef={searchRef}
            searchLabel="위치 검색"
            placeholder="도시·위치 검색"
            query={query}
            onQueryChange={setQuery}
            renderSource={(id) => (
              <SourceMultiSelect
                id={id}
                options={sourceOptions}
                value={selectedSources}
                onChange={setSelectedSources}
                fallbackFocusRef={filterTriggerRef}
              />
            )}
          />
        </MapFilterBar>
      </MapFilterPanel>
      <MapTabs
        value={mode}
        onValueChange={(value) => setMode(value as "map" | "list")}
      >
        <MapViewTabs
          ariaLabel="조회 방식"
          viewport={mapViewport}
          count={mode === "map" ? mapLocations.length : visibleLocations.length}
        />
        <MapTabPanel
          value="map"
          className="map-panel"
          forceMount
          hidden={mode !== "map"}
        >
          <MapStage
            className="weather-region-stage"
            view="map"
            summary={mode === "map" ? mapNotice : null}
            detail={mode === "map" ? detailPanel : null}
          >
            <VWorldMapView
              apiKey={process.env.NEXT_PUBLIC_VWORLD_API_KEY}
              center={initialCamera.center}
              className="absolute inset-0 h-full w-full"
              layerType="Base"
              testId="weather-map-canvas-container"
              containerRef={mapContainerRef}
              onLoad={(instance) => {
                map.current = instance;
                setMapReady(true);
                syncViewport(instance);
              }}
              onMoveEnd={(instance) => syncViewport(instance)}
              zoom={initialCamera.zoom}
            >
              <WeatherRegionBoundary request={displayedBoundary} />
              <VWorldWeatherClusters
                markers={regionLevel ? [] : markers}
                filterKey={JSON.stringify([mode, selectedKinds, selectedSources, query.trim().toLocaleLowerCase()])}
                viewportZoom={mapViewport?.zoom}
              />
              {regionLevel && !regional.length && visibleLocations.length ? (
                <p role="status">
                  행정구역 주소가 확인된 지점이 없습니다. 확대하면 개별 지점을
                  확인할 수 있습니다.
                </p>
              ) : null}
              {regionLevel
                ? markers.map((marker) => (
                    <VWorldWeatherMarker
                      key={marker.id}
                      regionKey={marker.id}
                      {...marker}
                    />
                  ))
                : null}
            </VWorldMapView>
          </MapStage>
        </MapTabPanel>
        <MapTabPanel
          value="list"
          className="list-panel"
          forceMount
          hidden={mode !== "list"}
        >
          {mode === "list" ? mapNotice : null}
          {mode === "list" ? <MapStage view="list">
            <div className="location-list map-list-overlay">
              {visibleLocations.map((location) => (
                <button
                  aria-pressed={selectedId === location.location_id}
                  key={location.location_id}
                  type="button"
                  className={
                    selectedId === location.location_id ? "selected" : ""
                  }
                  onClick={() => {
                    setSelectedId(location.location_id);
                    setBoundaryRequest({ latitude: location.latitude, longitude: location.longitude, level: boundaryLevel(mapViewport?.zoom ?? 10) });
                    setDetailCollapsed(!wide);
                    setDetailOpen(true);
                    setMode("map");
                    requestAnimationFrame(() => {
                      map.current?.resize();
                      // 앞서 시작한 이동을 멈추고, 시트가 덮지 않는 자리의 가운데에 바로 둔다.
                      map.current?.easeTo({
                        center: [location.longitude, location.latitude],
                        zoom: Math.max(map.current.getZoom(), 10),
                        offset: sheetOffset(map.current.getContainer()),
                        duration: 0,
                      });
                      detailRef.current?.focus();
                    });
                  }}
                >
                  <span className="list-pin" />
                  <span>
                    <strong>{location.name}</strong>
                    <small>
                      {location.location_id} · {location.latitude.toFixed(3)},{" "}
                      {location.longitude.toFixed(3)}
                    </small>
                  </span>
                  <span className="list-arrow">›</span>
                </button>
              ))}
            </div>
          </MapStage> : null}
        </MapTabPanel>
      </MapTabs>
    </MapWorkspace>
  );
}
