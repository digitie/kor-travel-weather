"use client";

import { AppMenu, type AppMenuLinkProps } from "@kor-travel/ui/app-menu";
import Link from "next/link";
import { createContext, use, useEffect, useRef, type ReactNode, type RefObject } from "react";

import { useWeatherOpsCapabilities, weatherOpsGroups } from "@/lib/ops-menu";

// 경로가 바뀌면 페이지 안의 셸도 교체된다. 서랍에서 선택한 경로만 루트에 보관한다.
const DrawerTarget = createContext<RefObject<string | null> | null>(null);

export function DrawerFocusProvider({ children }: { children: ReactNode }) {
  const target = useRef<string | null>(null);
  return <DrawerTarget value={target}>{children}</DrawerTarget>;
}

export function DrawerFocus({ pathname }: { pathname: string }) {
  const target = use(DrawerTarget);
  useEffect(() => {
    if (!target?.current) return;
    const destination = target.current;
    target.current = null;
    if (destination === pathname) document.getElementById("main-content")?.focus({ preventScroll: true });
  }, [pathname, target]);
  return null;
}

export function WeatherMenuLink(props: AppMenuLinkProps) {
  const target = use(DrawerTarget);
  const anchor = useRef<HTMLAnchorElement>(null);
  return <Link {...props} ref={anchor} onNavigate={() => {
    const link = anchor.current;
    if (target && link?.closest('[data-slot="admin-shell-drawer"]') && link.pathname !== location.pathname) {
      target.current = link.pathname;
    }
  }} />;
}

export function HomeOpsMenu() {
  const { advertised } = useWeatherOpsCapabilities();
  return <div className="sm:[&>nav]:grid sm:[&>nav]:grid-cols-2 xl:[&>nav]:grid-cols-3">
    <AppMenu label="운영 바로가기" selection="solid" groups={weatherOpsGroups(advertised?.capabilities ?? [])}
      linkComponent={WeatherMenuLink} orientation="vertical" />
  </div>;
}
