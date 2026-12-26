// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

// maplibre-gl v6 is ESM-only and dropped its default export; a namespace
// import keeps every `maplibregl.X` reference below working as both a value
// (`new maplibregl.Map(...)`, `new maplibregl.Marker(...)`) and a type
// (`maplibregl.ErrorEvent`, `maplibregl.IControl`), which named imports alone
// could not do without renaming every call site.
import { WeatherAlertChip } from "./weather-notices";
import * as maplibregl from "maplibre-gl";
import type {
  Map as MapLibreMap,
  MapLibreEvent,
  Marker as MapLibreMarker,
  PointLike,
  PositionAnchor,
} from "maplibre-gl";
import {
  DEFAULT_MAPLIBRE_WORKER_URL, MapStatusOverlay, mapStatusFallback, useMapBasemap, useMapRetry,
} from "@kor-travel/ui/map-engine";
import { MapMarkerSkipLink, MapMarkerSkipTarget, useClusterZoomAnnouncement } from "@kor-travel/ui/map-marker-skip";
import { MAP_MARKERS, clusterFlyZoom } from "@kor-travel/ui/map-markers";
import {
  focusClusterCanvas, updateClusterBubble,
} from "@kor-travel/ui/map-presentation";
import { useEffect, useId, useLayoutEffect, useMemo, useRef } from "react";
import type { CSSProperties, ReactNode, Ref } from "react";
import { abbreviateWeatherRegionName } from "@/lib/weather-regions";

import { isVWorldApiKeyConfigured, keylessTransformRequest } from "@kor-travel/ui/vworld-key";
import type { VWorldLayerType } from "@/lib/vworld-style";
import { VWorldMapView as UpstreamMapView, Marker as UpstreamMarker, useMap } from "vworld-map-web";

import {
  buildWeatherClusterData,
  weatherConditionIcon,
  weatherConditionLabel,
  type WeatherClusterData,
  type WeatherClusterMarker,
  type WeatherCondition,
  type WeatherMarkerDot,
  type WeatherMarkerStatus,
} from "@/lib/weather-clusters";

import "maplibre-gl/dist/maplibre-gl.css";

// Next.js's asset handling hashes the worker without its `maplibre-gl-shared.mjs`
// sibling, so the auto-detected worker URL 404s and every map mounts with no
// tiles. common `@kor-travel/ui/copy-maplibre-worker.mjs` (predev/prebuild) copies both files
// to public/maplibre; this points the client at them. Must run before the first
// `new maplibregl.Map(...)`, which is why it sits at module scope in the one file
// that constructs one, rather than inside the component.
maplibregl.setWorkerUrl(DEFAULT_MAPLIBRE_WORKER_URL);

// 지도 생성·제거·카메라·스타일·마커 생명주기는 GitHub 고정 산출물이 소유한다.
// 이 어댑터는 Weather의 무키 중립 배경과 타일 오류 회복 표시만 연결한다.
export type VWorldMapViewProps = {
  apiKey?: string;
  center: [number, number];
  zoom: number;
  layerType?: VWorldLayerType;
  minZoom?: number;
  maxZoom?: number;
  navigation?: boolean;
  scale?: boolean;
  className?: string;
  style?: CSSProperties;
  /** 지도 래퍼의 data-testid. kor-travel-map의 VWorldMapView testId와 같은 계약이다. */
  testId?: string;
  /** 지도 래퍼 요소. 지도 load 전 화면 범위 추정(컨테이너 크기)에 쓴다. */
  containerRef?: Ref<HTMLDivElement>;
  children?: ReactNode;
  onLoad?: (map: MapLibreMap) => void;
  onMoveEnd?: (map: MapLibreMap, event: MapLibreEvent) => void;
};

export const useVWorldMap = useMap;

// API 키가 없을 때도 위치 마커·이동·확대는 제공한다. upstream의 hasApiKey 경계에는
// 공개 sentinel을 넘기고 모든 raster 요청은 로컬 data URI로 바꿔 외부 요청을 막는다
// (common `keylessTransformRequest`).

/** 엔진 스타일 load 상한(vworld-map-web 1.1.0 `loadTimeoutMs`). 넘으면 `load-timeout` 판이다. */
const MAP_LOAD_TIMEOUT_MS = 15_000;

export function VWorldMapView({ apiKey, center, zoom, layerType = "Base", minZoom = 6,
  maxZoom = 19, navigation = true, scale = false, className, style, testId, containerRef, children,
  onLoad, onMoveEnd,
}: VWorldMapViewProps) {
  const configured = isVWorldApiKeyConfigured(apiKey);
  // 지연 안내의 다시 시도는 지도를 다시 마운트한다(타일 복구 상태도 새로 시작).
  const { attempt, retry } = useMapRetry();
  const skipId = useId();
  const basemap = useMapBasemap({ initialLayer: layerType });
  // 로딩·실패 판(common MapStatusOverlay)은 가장 가까운 위치 지정 조상을 덮으므로 이 영역은
  // 위치 지정 요소여야 한다 — 호출부 className이 absolute를 주지 않으면 relative를 더한다.
  // tabIndex=-1이면 다시 시도 뒤 판이 사라질 때 초점이 이 영역으로 돌아온다.
  // 키 없는 배경은 공개 표식 키 + 로컬 타일이라 `missing-api-key` 판은 오지 않는다.
  const positioned = /(^|\s)(absolute|fixed|relative|sticky)(\s|$)/.test(className ?? "");
  return <div ref={containerRef} aria-label="VWorld 날씨 지도" role="application" tabIndex={-1}
    className={positioned ? className : `relative ${className ?? ""}`.trim()} style={style} data-testid={testId}
    data-vworld-basemap={configured ? basemap.mapProps.layerType : "fallback"} data-vworld-key={configured ? "configured" : "missing"}>
    <MapMarkerSkipLink targetId={skipId} label="지도 건너뛰기" />
    <UpstreamMapView key={attempt} apiKey={configured ? apiKey.trim() : "weather-neutral-basemap"}
      loadTimeoutMs={MAP_LOAD_TIMEOUT_MS}
      loadingSkeleton={<MapStatusOverlay state="loading" onRetry={retry} />}
      errorFallback={mapStatusFallback}
      center={center} zoom={zoom} {...basemap.mapProps} minZoom={minZoom} maxZoom={maxZoom}
      navigation={navigation} scale={scale} geolocate={false}
      transformRequest={configured ? undefined : keylessTransformRequest}
      onLoad={onLoad} onMoveEnd={event => onMoveEnd?.(event.target, event)}
    >
      {children}
    </UpstreamMapView>
    <MapMarkerSkipTarget id={skipId} />
    {configured ? basemap.controls : null}
  </div>;
}

export type VWorldMarkerProps = {
  lngLat: [number, number];
  anchor?: PositionAnchor;
  offset?: PointLike;
  className?: string;
  selected?: boolean;
  ariaLabel?: string;
  title?: string;
  onClick?: (event: MouseEvent, marker: MapLibreMarker) => void;
  children: ReactNode;
};

/** Weather 내용은 앱이, 좌표·포털·마커 생명주기는 upstream이 소유한다. */
export function VWorldMarker({ onClick, title, ariaLabel, children, ...props }: VWorldMarkerProps) {
  return <UpstreamMarker {...props} onClick={onClick ? (event, _context, marker) => onClick(event, marker) : undefined}>
    <span title={title} aria-label={ariaLabel}>{children}</span>
  </UpstreamMarker>;
}

export type VWorldWeatherMarkerProps = Omit<VWorldMarkerProps, "children"> & {
  temperature: number | null;
  regionLabel?: string;
  condition: WeatherCondition;
  alertCount?: number;
  notice?: WeatherClusterMarker["notice"];
  regionKey?: string;
  dot?: WeatherMarkerDot | null;
  status?: WeatherMarkerStatus | null;
};

// 지역 대표와 개별 지점 모두 아이콘만 공용 크기로 맞추고 기온·특보는 그대로 표시한다.
const weatherIconStyle = {
  width: `${MAP_MARKERS.placeSize}px`,
  height: `${MAP_MARKERS.placeSize}px`,
  fontSize: `${MAP_MARKERS.placeIconSize}px`,
};

/** 점 표시의 클래스. 모양은 globals.css가 정한다. */
const dotClass = (dot: WeatherMarkerDot | null | undefined) => dot ? ` weather-marker-dot weather-marker-dot-${dot}` : "";

const STATUS_CARD: Record<WeatherMarkerStatus, { icon: string; label: string }> = {
  loading: { icon: "", label: "받는 중" },
  failed: { icon: "!", label: "받지 못함" },
  empty: { icon: "–", label: "정보 없음" },
};
const iconClass = (status: WeatherMarkerStatus | null | undefined) =>
  `vworld-weather-marker-icon${status === "loading" ? " weather-marker-loading-icon animate-spin" : ""}`;

export function WeatherMarkerLabel({ temperature, condition, alertCount = 0, regionLabel, status }: Pick<VWorldWeatherMarkerProps, "temperature" | "condition" | "alertCount" | "regionLabel" | "status">) {
  return <>
    <span aria-hidden="true" className={iconClass(status)} style={weatherIconStyle}>{status ? STATUS_CARD[status].icon : weatherConditionIcon(condition)}</span>
    <span className="vworld-weather-marker-copy">{regionLabel ? <small title={regionLabel}>{abbreviateWeatherRegionName(regionLabel)}</small> : null}
      <strong>{status ? STATUS_CARD[status].label : temperature === null ? "—" : `${Math.round(temperature)}°`}</strong>
      {/* 그림이 뜻을 전하므로 글자는 그림이 없을 때만 적는다. */}
      {condition === "unknown" && !status ? <small>{weatherConditionLabel(condition)}</small> : null}
    </span>
    {alertCount > 0 ? <span aria-label={`특보 ${alertCount}건`} className="weather-marker-badge">{alertCount}</span> : null}
  </>;
}

/**
 * Weather marker from maplibre-vworld-react's WeatherMarker model, adapted to
 * the admin's data contract. It uses a deterministic pill/pin visual and
 * keeps the alert count visible without putting provider keys in the DOM.
 */
export function VWorldWeatherMarker({
  temperature,
  condition,
  alertCount = 0,
  notice,
  regionLabel,
  regionKey,
  dot,
  status,
  ...markerProps
}: VWorldWeatherMarkerProps) {
  return (
    <VWorldMarker
      {...markerProps}
      // The expanded weather marker is a pill, not a pointed pin. Its
      // geographic coordinate must therefore be its visual centre. Callers
      // can still opt into `anchor="bottom"` when providing a pointed
      // marker shape.
      anchor={markerProps.anchor ?? "center"}
      className={`weather-marker vworld-weather-marker weather-marker-${condition}${regionKey ? " weather-region-marker" : ""}${dotClass(dot)}${markerProps.selected ? " selected" : ""}`}
    >
      {regionKey ? <><svg className="weather-region-link" aria-hidden="true" width="1" height="1"><line x1="0" y1="0" x2="0" y2="0" /></svg><span className="weather-region-origin" aria-hidden="true" /></> : null}
      <button
        aria-label={markerProps.ariaLabel}
        aria-pressed={markerProps.selected}
        className="vworld-weather-marker-button"
        title={markerProps.title}
        type="button"
      >
        {notice && !dot && <WeatherAlertChip notice={notice} />}
        <WeatherMarkerLabel temperature={temperature} condition={condition} alertCount={alertCount} regionLabel={regionLabel} status={status} />
      </button>
    </VWorldMarker>
  );
}

const WEATHER_CLUSTER_SOURCE_ID = "kor-weather-marker-clusters";

function createWeatherClusterElement(
  pointCount: number,
  onClick: () => void,
): HTMLButtonElement {
  const element = document.createElement("button");
  element.type = "button";
  element.className = "vworld-weather-cluster";
  element.dataset.clusterSize = pointCount < 100 ? "small" : pointCount < 1000 ? "medium" : "large";
  updateClusterBubble(element, {
    count: pointCount,
    label: quantity => `날씨 지점 ${quantity} 묶음 — 눌러 확대`,
  });
  element.title = element.getAttribute("aria-label") ?? "";
  element.addEventListener("click", (event) => {
    event.stopPropagation();
    onClick();
  });
  return element;
}

function createWeatherClusterPointElement(
  marker: WeatherClusterMarker,
  onClick: () => void,
): HTMLDivElement {
  // Keep the MapLibre root as the transparent, centre-anchored wrapper used
  // by VWorldWeatherMarker. The styled control must be a child; applying both
  // wrapper and button classes to one element would let the wrapper's reset
  // styles hide the weather chip.
  const element = document.createElement("div");
  element.className = `weather-marker vworld-weather-marker weather-point-marker weather-marker-${marker.condition}${dotClass(marker.dot)}${marker.selected ? " selected" : ""}`;
  const button = document.createElement("button");
  button.type = "button";
  button.className = "vworld-weather-marker-button";
  button.setAttribute("aria-label", marker.ariaLabel);
  button.setAttribute("aria-pressed", String(marker.selected === true));
  if (marker.title) button.title = marker.title;
  const icon = document.createElement("span");
  icon.className = iconClass(marker.status);
  Object.assign(icon.style, weatherIconStyle);
  icon.setAttribute("aria-hidden", "true");
  icon.textContent = marker.status ? STATUS_CARD[marker.status].icon : weatherConditionIcon(marker.condition);
  const copy = document.createElement("span");
  copy.className = "vworld-weather-marker-copy";
  const temperature = document.createElement("strong");
  temperature.textContent = marker.status ? STATUS_CARD[marker.status].label : marker.temperature === null ? "—" : `${Math.round(marker.temperature)}°`;
  const label = document.createElement("small");
  label.textContent = weatherConditionLabel(marker.condition);
  copy.append(temperature);
  if (marker.condition === "unknown" && !marker.status) copy.append(label);
  button.append(icon, copy);
  if (marker.notice && !marker.dot) {
    const chip = document.createElement("span");
    chip.className = "weather-alert-chip";
    chip.dataset.tone = marker.notice.tone;
    const label = document.createElement("span");
    label.textContent = marker.notice.status || marker.notice.title;
    if (marker.notice.issued) {
      const issued = document.createElement("span");
      issued.className = "weather-issued";
      issued.textContent = marker.notice.issued + " 발표";
      label.append(issued);
    }
    chip.append(label);
    button.append(chip);
  }
  if ((marker.alertCount ?? 0) > 0) {
    const badge = document.createElement("span");
    badge.className = "weather-marker-badge";
    badge.textContent = String(marker.alertCount);
    badge.setAttribute("aria-label", `특보 ${marker.alertCount}건`);
    button.append(badge);
  }
  button.addEventListener("click", (event) => {
    event.stopPropagation();
    onClick();
  });
  // 겹친 카드가 옆으로 이동해도 지도상의 원좌표를 보여 준다.
  const link = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  link.classList.add("weather-region-link");
  link.setAttribute("aria-hidden", "true");
  link.setAttribute("width", "1");
  link.setAttribute("height", "1");
  link.append(document.createElementNS("http://www.w3.org/2000/svg", "line"));
  const origin = document.createElement("span");
  origin.className = "weather-region-origin";
  origin.setAttribute("aria-hidden", "true");
  element.append(link, origin, button);
  return element;
}

function weatherClusterMarkerKey(marker: WeatherClusterMarker): string {
  return [
    marker.id,
    marker.lngLat[0],
    marker.lngLat[1],
    marker.temperature,
    marker.condition,
    marker.alertCount ?? 0,
    marker.notice?.tone ?? "",
    marker.selected === true,
    marker.dot ?? "",
    marker.status ?? "",
    marker.ariaLabel,
    marker.title ?? "",
  ].join("|");
}

/**
 * Weather-specific native MapLibre clustering. The source uses MapLibre's
 * worker-backed GeoJSON clustering while the visible cluster and weather point
 * markers remain DOM buttons, preserving the library marker look and keyboard
 * accessibility. Only features currently rendered in the viewport receive a
 * DOM marker, so a nationwide station catalog does not create hundreds of
 * React portals on every pan.
 */
export function VWorldWeatherClusters({
  markers,
  filterKey = WEATHER_CLUSTER_SOURCE_ID,
  viewportZoom,
  clusterRadius = MAP_MARKERS.clusterRadius,
  clusterMaxZoom = MAP_MARKERS.clusterMaxZoom,
}: {
  markers: ReadonlyArray<WeatherClusterMarker>;
  filterKey?: string;
  viewportZoom?: number;
  clusterRadius?: number;
  clusterMaxZoom?: number;
}) {
  const map = useVWorldMap();
  const { begin, status } = useClusterZoomAnnouncement(filterKey);
  // 필터가 바뀌면 공용 훅이 이전 요청을 무효화한다. 지도 소스는 다시 만들지 않는다.
  const beginRef = useRef(begin);
  const viewportZoomRef = useRef(viewportZoom);
  useLayoutEffect(() => {
    beginRef.current = begin;
    viewportZoomRef.current = viewportZoom;
  }, [begin, viewportZoom]);
  const data = useMemo(() => buildWeatherClusterData(markers), [markers]);
  const dataRef = useRef<WeatherClusterData>(data);
  useLayoutEffect(() => { dataRef.current = data; }, [data]);
  const markerByIdRef = useRef(new Map<string, WeatherClusterMarker>());
  useLayoutEffect(() => { markerByIdRef.current = new Map(markers.map((marker) => [marker.id, marker])); }, [markers]);

  useLayoutEffect(() => {
    if (!map) return;
    const source = map.getSource(WEATHER_CLUSTER_SOURCE_ID) as maplibregl.GeoJSONSource | undefined;
    source?.setData(data);
  }, [data, map]);

  useEffect(() => {
    if (!map) return;
    const sourceId = WEATHER_CLUSTER_SOURCE_ID;
    const clusterLayerId = `${sourceId}-clusters`;
    const pointLayerId = `${sourceId}-points`;
    const markerPool = new Map<string, maplibregl.Marker>();
    const markerKeys = new Map<string, string>();
    let onScreen = new Set<string>();
    let frame = 0;
    let selection = 0;
    let pending: {
      task: ReturnType<typeof begin>; scope: typeof begin; zoom: number; center: [number, number];
      source: maplibregl.GeoJSONSource; arrived: boolean;
    } | undefined;
    const cancel = () => {
      selection++;
      pending?.task.cancel();
      pending = undefined;
    };
    const moving = (event: object) => {
      if (!pending || (event as { weatherZoom?: number }).weatherZoom !== selection) cancel();
    };
    const atTarget = (target: NonNullable<typeof pending>) => {
      const center = map.getCenter();
      return target.scope === beginRef.current && target.source === map.getSource(sourceId) &&
        Math.abs(map.getZoom() - target.zoom) <= 1e-6 &&
        Math.abs(center.lng - target.center[0]) <= 1e-5 && Math.abs(center.lat - target.center[1]) <= 1e-5;
    };
    const moved = (event: object) => {
      if (!pending || (event as { weatherZoom?: number }).weatherZoom !== selection) return;
      if (!atTarget(pending)) return cancel();
      pending.arrived = true;
      pending.task.moved(String(selection));
    };

    const ensureSource = () => {
      if (!map.isStyleLoaded()) return false;
      if (!map.getSource(sourceId)) {
        map.addSource(sourceId, {
          type: "geojson",
          data: dataRef.current,
          cluster: true,
          clusterRadius,
          clusterMaxZoom,
        });
      }
      if (!map.getLayer(clusterLayerId)) {
        map.addLayer({
          id: clusterLayerId,
          type: "circle",
          source: sourceId,
          filter: ["has", "point_count"],
          paint: { "circle-radius": 1, "circle-opacity": 0 },
        });
      }
      if (!map.getLayer(pointLayerId)) {
        map.addLayer({
          id: pointLayerId,
          type: "circle",
          source: sourceId,
          filter: ["!", ["has", "point_count"]],
          paint: { "circle-radius": 1, "circle-opacity": 0 },
        });
      }
      return true;
    };

    const removeMarker = (id: string) => {
      markerPool.get(id)?.remove();
      markerPool.delete(id);
      markerKeys.delete(id);
    };

    const updateMarkers = () => {
      frame = 0;
      if (!ensureSource()) return;
      const next = new Set<string>();
      const seen = new Set<string>();
      for (const feature of map.querySourceFeatures(sourceId)) {
        if (feature.geometry.type !== "Point") continue;
        const coordinates = feature.geometry.coordinates as [number, number];
        const properties = (feature.properties ?? {}) as Record<string, unknown>;
        const isCluster = properties.point_count !== undefined;
        if (isCluster) {
          const clusterId = Number(properties.cluster_id);
          const count = Number(properties.point_count);
          if (!Number.isSafeInteger(clusterId) || clusterId < 0 || !Number.isSafeInteger(count) || count < 2) continue;
          const id = `cluster-${clusterId}`;
          if (seen.has(id)) continue;
          seen.add(id);
          const clusterKey = `${count}|${coordinates[0]}|${coordinates[1]}`;
          if (markerKeys.get(id) !== clusterKey) {
            const wasOnScreen = onScreen.has(id);
            removeMarker(id);
            const element = createWeatherClusterElement(count, () => {
              const clusterSource = map.getSource(sourceId) as maplibregl.GeoJSONSource | undefined;
              if (!clusterSource) return;
              cancel();
              const request = selection;
              const input = dataRef.current;
              const scope = beginRef.current;
              void clusterSource.getClusterExpansionZoom(clusterId).then((expansionZoom) => {
                // 비동기 조회 중 필터나 지도 스타일이 바뀌면 이전 묶음으로 이동하지 않는다.
                if (request !== selection || scope !== beginRef.current || input !== dataRef.current || markerPool.get(id) !== nextMarker || map.getSource(sourceId) !== clusterSource) return;
                const zoom = clusterFlyZoom(map.getZoom(), expansionZoom);
                // 확대하면 묶음 버튼이 사라진다. 조회 중 다른 곳으로 옮긴 포커스는 건드리지 않는다.
                focusClusterCanvas(element, map.getCanvas());
                pending = { task: scope(), scope, center: coordinates, zoom, source: clusterSource, arrived: false };
                map.easeTo({ center: coordinates, zoom, duration: 350 }, { weatherZoom: request });
              }).catch(() => {
                if (request === selection) cancel();
              });
            });
            const nextMarker = new maplibregl.Marker({ element }).setLngLat(coordinates);
            markerPool.set(id, nextMarker);
            markerKeys.set(id, clusterKey);
            if (wasOnScreen) nextMarker.addTo(map);
          } else {
            markerPool.get(id)?.setLngLat(coordinates);
          }
          next.add(id);
          if (!onScreen.has(id)) markerPool.get(id)?.addTo(map);
          continue;
        }

        const markerId = String(properties.marker_id ?? "");
        const marker = markerByIdRef.current.get(markerId);
        if (!marker || seen.has(`point-${markerId}`)) continue;
        const id = `point-${markerId}`;
        seen.add(id);
        const key = weatherClusterMarkerKey(marker);
        if (markerKeys.get(id) !== key) {
          const wasOnScreen = onScreen.has(id);
          removeMarker(id);
          const element = createWeatherClusterPointElement(marker, () => {
            cancel();
            markerByIdRef.current.get(markerId)?.onClick?.();
          });
          const nextMarker = new maplibregl.Marker({ element }).setLngLat(coordinates);
          markerPool.set(id, nextMarker);
          markerKeys.set(id, key);
          if (wasOnScreen) nextMarker.addTo(map);
        } else {
          markerPool.get(id)?.setLngLat(coordinates);
        }
        next.add(id);
        if (!onScreen.has(id)) markerPool.get(id)?.addTo(map);
      }
      for (const id of onScreen) {
        if (!next.has(id)) removeMarker(id);
      }
      onScreen = next;
    };

    const scheduleUpdate = () => {
      if (frame !== 0) return;
      frame = requestAnimationFrame(updateMarkers);
    };
    const handleStyleData = () => {
      if (ensureSource()) scheduleUpdate();
    };

    ensureSource();
    // 타일에 포함되지만 화면 밖이거나 배치 중 숨겨진 카드는 제외한다.
    const idle = () => {
      scheduleUpdate();
      if (!pending?.arrived) return;
      const latest = pending;
      // moveend로 갱신한 뷰포트의 setData 이후 idle만 읽는다. 새 자료가 오면 다음 idle을 기다린다.
      if (viewportZoomRef.current !== undefined && Math.abs(viewportZoomRef.current - latest.zoom) > 1e-6) return;
      const rendered = dataRef.current;
      cancelAnimationFrame(readFrame);
      const read = () => {
        if (pending !== latest || map.isMoving()) return;
        if (!atTarget(latest)) return cancel();
        if (rendered !== dataRef.current) return;
        if (!map.isSourceLoaded(sourceId) || !map.isStyleLoaded()) return;
        const view = map.getContainer().getBoundingClientRect();
        if (!view.width || !view.height) return cancel();
        let points = 0;
        let clusters = 0;
        for (const [id, marker] of markerPool) {
          const element = marker.getElement();
          const control = element.querySelector("button") ?? element;
          const rect = control.getBoundingClientRect();
          if (!rect.width || !rect.height || rect.right <= view.left || rect.left >= view.right ||
              rect.bottom <= view.top || rect.top >= view.bottom ||
              control.checkVisibility?.({ visibilityProperty: true, opacityProperty: true }) === false) continue;
          if (id.startsWith("cluster-")) clusters++;
          else points++;
        }
        latest.task.displayed(String(selection), { points, clusters });
        pending = undefined;
      };
      // 마커 추가로 예약된 부모의 충돌 회피 배치가 끝난 뒤 실제 버튼을 센다.
      readFrame = requestAnimationFrame(() => {
        readFrame = requestAnimationFrame(() => { readFrame = requestAnimationFrame(read); });
      });
    };
    let readFrame = 0;
    map.on("movestart", moving);
    map.on("moveend", moved);
    map.on("moveend", scheduleUpdate);
    map.on("zoomend", scheduleUpdate);
    map.on("sourcedata", scheduleUpdate);
    map.on("idle", idle);
    map.on("styledata", handleStyleData);
    scheduleUpdate();

    return () => {
      if (frame !== 0) cancelAnimationFrame(frame);
      map.off("moveend", scheduleUpdate);
      map.off("zoomend", scheduleUpdate);
      map.off("sourcedata", scheduleUpdate);
      map.off("idle", idle);
      map.off("movestart", moving);
      map.off("moveend", moved);
      cancel();
      if (readFrame) cancelAnimationFrame(readFrame);
      map.off("styledata", handleStyleData);
      for (const marker of markerPool.values()) marker.remove();
      markerPool.clear();
      markerKeys.clear();
      onScreen = new Set();
      try {
        if (map.getLayer(clusterLayerId)) map.removeLayer(clusterLayerId);
        if (map.getLayer(pointLayerId)) map.removeLayer(pointLayerId);
        if (map.getSource(sourceId)) map.removeSource(sourceId);
      } catch {
        // MapLibre may already be tearing down the style.
      }
    };
  }, [clusterMaxZoom, clusterRadius, map]);

  return <>{status}</>;
}
