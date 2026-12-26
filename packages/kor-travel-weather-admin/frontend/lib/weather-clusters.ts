import type { WeatherNotice } from "./weather-alerts";
import type { Feature, FeatureCollection, Point } from "geojson";

export type WeatherCondition = "sunny" | "cloudy" | "rainy" | "snowy" | "storm" | "unknown";

/** 점의 뜻: 받는 중, 받지 못함, 자료 없음, 상세를 여는 동안 줄인 다른 지역. */
export type WeatherMarkerDot = "loading" | "failed" | "empty" | "reduced";

export type WeatherMarkerStatus = Exclude<WeatherMarkerDot, "reduced">;

export type WeatherClusterMarker = {
  id: string;
  lngLat: [number, number];
  temperature: number | null;
  condition: WeatherCondition;
  alertCount?: number;
  notice?: WeatherNotice;
  selected?: boolean;
  /** 카드 대신 점으로 그리는 까닭. 없으면 카드다. */
  dot?: WeatherMarkerDot | null;
  /** 카드로 두지만 보일 날씨가 없는 까닭. 기온 자리에 적는다. */
  status?: WeatherMarkerStatus | null;
  ariaLabel: string;
  title?: string;
  onClick?: () => void;
};

export type WeatherClusterProperties = {
  marker_id: string;
  condition: WeatherCondition;
  temperature: number | null;
  alert_count: number;
  selected: boolean;
  label: string;
};

export type WeatherClusterFeature = Feature<Point, WeatherClusterProperties>;
export type WeatherClusterData = FeatureCollection<Point, WeatherClusterProperties>;

/**
 * Build the point source consumed by MapLibre's native `cluster:true` source.
 * Invalid coordinates are ignored at the map boundary so one malformed API row
 * cannot prevent the remaining weather markers from rendering.
 */
export function buildWeatherClusterData(
  markers: ReadonlyArray<WeatherClusterMarker>,
): WeatherClusterData {
  const features: WeatherClusterFeature[] = [];
  for (const marker of markers) {
    const [longitude, latitude] = marker.lngLat;
    if (
      !Number.isFinite(longitude) ||
      !Number.isFinite(latitude) ||
      longitude < -180 ||
      longitude > 180 ||
      latitude < -90 ||
      latitude > 90
    ) {
      continue;
    }
    features.push({
      type: "Feature",
      geometry: { type: "Point", coordinates: [longitude, latitude] },
      properties: {
        marker_id: marker.id,
        condition: marker.condition,
        temperature: marker.temperature,
        alert_count: Math.max(0, marker.alertCount ?? 0),
        selected: marker.selected === true,
        label: marker.title ?? marker.ariaLabel,
      },
    });
  }
  return { type: "FeatureCollection", features };
}

/** 값이 없는 지점을 실제 기상 상태로 표시하지 않는다. 두 마커 렌더 경로가 공유한다. */
export function weatherConditionIcon(condition: WeatherCondition): string {
  return { sunny: "☀️", cloudy: "☁️", rainy: "🌧️", snowy: "❄️", storm: "⚡", unknown: "?" }[condition];
}

export function weatherConditionLabel(condition: WeatherCondition): string {
  return { sunny: "맑음", cloudy: "구름", rainy: "비", snowy: "눈", storm: "뇌우", unknown: "정보 없음" }[condition];
}
