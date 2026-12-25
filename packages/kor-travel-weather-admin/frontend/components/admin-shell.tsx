// SPDX-License-Identifier: GPL-3.0-or-later
"use client";
// Hallmark · genre: editorial-utilitarian · macrostructure: Rail-Workbench · design-system: design.md · designed-as-app

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useRef, useState, type ReactNode } from "react";
import { readRequestId } from "@kor-travel/ui/request-id";
import { AdminIdentity } from "@kor-travel/ui/admin-identity";
import { AdminRolesNotice } from "@kor-travel/ui/admin-roles-notice";
import { AdminBrandLink, AdminLogoutButton, AdminShell as CommonAdminShell } from "@kor-travel/ui/admin-shell";
import { AppMenu } from "@kor-travel/ui/app-menu";

import { DrawerFocus, WeatherMenuLink } from "@/components/weather-ops-menu";
import { activeWeatherMenuId, useWeatherOpsCapabilities, weatherAdminMenu } from "@/lib/ops-menu";
import { HelpTip } from "@/components/help-tip";
import { failureText } from "@/lib/error-text";
import { ADMIN_AREA, RAIL_SERVICE } from "@/lib/admin-brand";
import { identityRoles, useWeatherAdminRoles } from "@/lib/admin-identity";
import {
  beginAdminLogout,
  cancelPendingAdminLogout,
  publishAdminLogout,
} from "@/lib/admin-auth-events";

const SIDEBAR_COLLAPSED_KEY = "kor-travel-weather:sidebar-collapsed";

export type AdminShellProps = {
  /** 페이지 이름. 상단 바에 "날씨 - {title}"로 한 줄 표시한다. */
  title: string;
  /** 상단 바 제목 옆의 작은 한 줄 설명(좁으면 말줄임, 전체 문장은 title 속성). */
  description?: string;
  /** 제목 옆 도움말 팝오버 본문. 상단 바 동작 영역의 첫 아이콘 버튼이 된다. */
  help?: ReactNode;
  helpVariant?: "help" | "info";
  /** 상단 바 오른쪽 동작. 모바일 폭에서는 아이콘 버튼 1~2개로 둔다. */
  actions?: ReactNode;
  /**
   * 본문이 뷰포트의 남은 높이를 채운다(날씨 지도 작업면). 본문을 세로 flex로 만들어 자식이
   * `flex-1`로 남은 높이를 받고, 넘치면 본문 안에서만 스크롤한다.
   */
  fillViewport?: boolean;
  children: ReactNode;
};

/**
 * 날씨 관리자 화면 셸 — @kor-travel/ui `AdminShell` + `AppMenu`.
 * lg(1024px) 이상은 좌측 rail(접힘 4rem), 미만은 상단 바 메뉴 버튼으로 여는 좌측 drawer다.
 * 페이지 제목·설명·동작은 한 줄 상단 바에만 둔다(페이지 h1은 상단 바가 유일하다).
 */
export function AdminShell({
  title,
  description,
  help,
  helpVariant,
  actions,
  fillViewport = false,
  children,
}: AdminShellProps) {
  const pathname = usePathname();
  const { advertised } = useWeatherOpsCapabilities();
  const groups = weatherAdminMenu(advertised?.capabilities ?? []);
  const helpTip = help ? (
    <HelpTip label={title} variant={helpVariant}>
      {help}
    </HelpTip>
  ) : null;
  return (
    <CommonAdminShell
      actions={
        helpTip || actions ? (
          <>
            {helpTip}
            {actions}
          </>
        ) : undefined
      }
      area={ADMIN_AREA}
      brand={({ collapsed }) => (
        <AdminBrandLink
          collapsed={collapsed}
          href="/"
          brand={ADMIN_AREA}
          compact={null}
          ariaLabel={`${ADMIN_AREA} 홈`}
          linkComponent={Link}
        />
      )}
      collapsedStorageKey={SIDEBAR_COLLAPSED_KEY}
      description={description}
      fillViewport={fillViewport}
      mainClassName={
        fillViewport
          ? "flex min-h-0 flex-col overflow-y-auto p-3"
          : "px-4 py-5 lg:px-6 lg:py-6"
      }
      menu={
        <AppMenu
          activeItemId={activeWeatherMenuId(groups, pathname)}
          groups={groups}
          selection="solid"
          label="주요 메뉴"
          linkComponent={WeatherMenuLink}
          pathname={pathname}
          testId="weather-common-menu"
        />
      }
      navigationKey={pathname}
      railFooter={({ collapsed }) => (
        <>
          <WeatherIdentity collapsed={collapsed} />
          <WeatherLogout collapsed={collapsed} />
        </>
      )}
      railTone="brand"
      railService={RAIL_SERVICE}
      testId="weather-admin-shell"
      title={title}
    >
      <DrawerFocus pathname={pathname} />
      <WeatherRolesNotice />
      {children}
    </CommonAdminShell>
  );
}

/**
 * rail 하단 계정·권한(`GET /v1/admin/me`). 조회 전이나 조회 실패면 비워 두고 로그아웃만 남긴다. 응답은 왔지만 역할 형식이
 * 틀리면 "권한 확인 불가"로 보인다(최소 권한 — 로딩 중에 관리자로 미리 보이지 않는다).
 */
function WeatherIdentity({ collapsed }: { collapsed: boolean }) {
  const { roles, actor } = useWeatherAdminRoles();
  if (roles.status === "pending") return null;
  return (
    <AdminIdentity
      collapsed={collapsed}
      name={actor}
      roles={identityRoles(roles)}
      rolesStatus={roles.status}
      testId="weather-admin-identity"
    />
  );
}

/** 역할 응답 형식 오류 안내(AC-17). 셸·로그아웃·읽기 화면은 그대로 두고 다시 받기만 제안한다. */
function WeatherRolesNotice() {
  const { identity, roles } = useWeatherAdminRoles();
  return (
    // 안내 상자와 다시 확인한 결과가 한 묶음이라 여백은 바깥에 둔다.
    <div className="mb-3 empty:hidden">
      <AdminRolesNotice
        status={roles.status}
        onRetry={() => void identity.refetch()}
        retrying={identity.isFetching}
        testId="weather-admin-roles-notice"
      />
    </div>
  );
}

/** 세션 보호와 다른 탭 통지는 앱에서 처리하고 표시 상태는 공용 버튼에 전달한다. */
function WeatherLogout({ collapsed }: { collapsed: boolean }) {
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);
  async function logout() {
    if (inFlight.current || !beginAdminLogout()) return;
    inFlight.current = true;
    setBusy(true);
    setError(null);
    try {
      const response = await fetch("/api/auth/logout", {
        method: "POST",
        signal: AbortSignal.timeout(5000),
      });
      if (!response.ok) throw Object.assign(new Error("logout failed"), { requestId: readRequestId(await response.text(), response.headers) });
      publishAdminLogout();
      window.location.assign("/login");
    } catch (reason) {
      cancelPendingAdminLogout();
      setError(failureText("로그아웃하지 못했습니다. 다시 시도해 주세요.", reason));
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }
  return (
    <AdminLogoutButton
      collapsed={collapsed}
      onLogout={logout}
      pending={busy}
      error={error}
    />
  );
}
