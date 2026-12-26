import { MAP_MARKERS } from "@kor-travel/ui/map-markers";
import type { Location, WeatherRegionProjection } from "./api";

/** 전역/필터 목록과 대표 캐시의 선택 보존 규칙을 한 곳에서 판정한다. */
export function weatherSelectionLoading(state: { needsSourceCatalog: boolean; sourceLoading: boolean; catalogLoading: boolean; query: string; catalogError?: string | null; regionProjection?: Pick<WeatherRegionProjection, "ready"> | null }): boolean {
  return (state.needsSourceCatalog ? state.sourceLoading : state.catalogLoading)
    || (!state.needsSourceCatalog && !state.query.trim() && Boolean(state.catalogError) && Boolean(state.regionProjection?.ready));
}

const REGION_SHORT_NAMES: Readonly<Record<string, string>> = {
  충청북도: "충북", 충청남도: "충남", 경상북도: "경북", 경상남도: "경남",
  전라북도: "전북", 전북특별자치도: "전북", 전라남도: "전남",
};

/** 표시만 축약한다. 원래 위치명·주소·지역별 그룹 키는 변경하지 않는다. */
export function abbreviateWeatherRegionName(name: string): string {
  return name.trim().split(/\s+/u).map(part => REGION_SHORT_NAMES[part]
    ?? part.replace(/(?:특별자치도|특별자치시|특별시|광역시|자치도|자치시|시|도)$/u, ""))
    .join(" ");
}

export function weatherRegionLevel(zoom: number) {
  // 지점 군집의 마지막 줌에는 시군구 대표 대신 실제 지점을 지도에 전달한다.
  return zoom < 8 ? "sido" : zoom < MAP_MARKERS.clusterMaxZoom ? "sigungu" : null;
}

/** 행정구역별 중심에 가장 가까운 실제 지점을 고른다. 기상 코드를 평균내지 않는다. */
export function weatherRepresentatives(locations: Location[], zoom: number, initialProjection?: WeatherRegionProjection | null): { location: Location; label: string }[] {
  const level = weatherRegionLevel(zoom);
  if (!level) return locations.map(location => ({ location, label: location.name }));
  if (initialProjection?.ready) return initialProjection.items.filter(row => row.level === level)
    .map(row => ({ location: row.location, label: row.label }));
  const groups = new Map<string, Location[]>();
  for (const location of locations) {
    if (!location.sido_name || (level === "sigungu" && !location.sigungu_name)) continue;
    const label = [location.sido_name, ...(level === "sigungu" ? [location.sigungu_name] : [])].join(" ");
    const group = groups.get(label) ?? []; group.push(location); groups.set(label, group);
  }
  return [...groups].map(([label, group]) => {
    const lon = group.reduce((n, p) => n + p.longitude, 0) / group.length;
    const lat = group.reduce((n, p) => n + p.latitude, 0) / group.length;
    const distance = (p: Location) => (p.longitude - lon) ** 2 + (p.latitude - lat) ** 2;
    let representative = group[0];
    let nearest = Infinity;
    for (const point of group) {
      const next = distance(point);
      if (next < nearest || (next === nearest && point.location_id.localeCompare(representative.location_id) < 0)) {
        representative = point; nearest = next;
      }
    }
    return { label, location: representative };
  }).sort((a, b) => a.label.localeCompare(b.label));
}

/** 상세 제목 아래에 적는 지역. 지도 카드에는 지역 이름이 나오므로, 그 지역의 대표 지점이면 그렇다고 적는다. */
export function weatherRegionNote(selected: Location, locations: Location[], initialProjection?: WeatherRegionProjection | null): string | null {
  const region = selected.sigungu_name;
  if (!region) return null;
  // 지도 배율이 바뀌어도 문구가 바뀌지 않게 늘 시군구의 대표로 판정한다.
  if (weatherRepresentatives(locations, 9, initialProjection).some(row => row.location.location_id === selected.location_id)) return `${region} 대표 지점`;
  return region === selected.name ? null : region;
}
