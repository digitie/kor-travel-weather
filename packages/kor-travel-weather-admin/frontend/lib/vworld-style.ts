import type { StyleSpecification } from "maplibre-gl";

import {
  createVWorldStyle, getVWorldTileUrl as upstreamTileUrl,
  getVWorldMaxZoom as upstreamMaxZoom, redactVWorldUrl, type VWorldMapType,
} from "vworld-map-core";
import { isVWorldApiKeyConfigured, keylessMapStyle } from "@kor-travel/ui/vworld-key";

export { redactVWorldUrl };
export type VWorldLayerType = "Base" | "gray" | "midnight" | "Hybrid" | "Satellite";
const mapType: Record<VWorldLayerType, VWorldMapType> = {
  Base: "base", gray: "gray", midnight: "midnight", Hybrid: "hybrid", Satellite: "satellite",
};
export function getVWorldMaxZoom(layerType: VWorldLayerType) {
  return upstreamMaxZoom(mapType[layerType]);
}

/**
 * 쓸 수 있는 브라우저 타일 키인가(common `@kor-travel/ui/vworld-key`). 빈 값·`CHANGE_ME` 같은 자리표시자,
 * 영숫자·`-`·`_` 밖 문자가 든 값은 키 없음이다.
 */
export { isVWorldApiKeyConfigured };

/**
 * Build the VWorld WMTS URL used by maplibre-vworld-react's web adapter.
 * The key is public by design (it is part of each tile request), but it is
 * still trimmed/encoded so an env-injected newline cannot invalidate tiles.
 */
export function getVWorldTileUrl(apiKey: string, layerType: VWorldLayerType): string {
  return upstreamTileUrl(apiKey, mapType[layerType]);
}

/** Build a VWorld raster style, or a neutral MapLibre fallback without a key. */
export function buildVWorldStyle(
  apiKey: string | undefined,
  layerType: VWorldLayerType = "Base",
): StyleSpecification {
  if (!isVWorldApiKeyConfigured(apiKey)) return keylessMapStyle("#e9eef4");

  return createVWorldStyle(apiKey, mapType[layerType]);
}
