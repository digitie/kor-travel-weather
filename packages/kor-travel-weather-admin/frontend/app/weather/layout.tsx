import type { Viewport } from "next";
import type { ReactNode } from "react";

// 하단·가로 방향 상세 시트가 있는 지도에서만 안전 영역을 직접 반영한다.
export const viewport: Viewport = { width: "device-width", initialScale: 1, viewportFit: "cover" };

export default function WeatherLayout({ children }: { children: ReactNode }) {
  return children;
}
