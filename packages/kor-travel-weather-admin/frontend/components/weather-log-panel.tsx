"use client";

import { OpsLogConsole } from "@kor-travel/ui/ops";
import { Button } from "@kor-travel/ui/primitives";
import Link from "next/link";
import { Fragment, useMemo, useState, useSyncExternalStore, type ReactNode } from "react";

import { WeatherLogs } from "@/components/weather-ops-explorers";
import type { WeatherLive } from "@/components/weather-ops-live";
import { subscribeAdminLogout } from "@/lib/admin-auth-events";
import { opsHref } from "@/lib/ops-client";
import { loadWeatherLogs, loadWeatherTimeline } from "@/lib/ops-log-adapter";

type Phase = "ready" | "checking" | "locked";

// 화면별로 탭 상태를 구독한다. 이전 세션에서 시작한 검사는 로그아웃이나 탭 이탈 후 무효다.
function logSession(verify: () => Promise<boolean>) {
  let snapshot = { phase: "ready" as Phase, revision: 0 };
  function subscribe(notify: () => void) {
    let active = true;
    function change(phase: Phase) {
      snapshot = { phase, revision: snapshot.revision + 1 };
      notify();
    }
    function suspend() {
      change("locked");
    }
    async function resume() {
      if (document.hidden || snapshot.phase === "checking") return;
      change("checking");
      const pending = snapshot;
      const allowed = await verify().catch(() => false);
      if (active && pending === snapshot) change(allowed && !document.hidden ? "ready" : "locked");
    }
    function visibility() {
      if (document.hidden) suspend();
      else void resume();
    }
    function restore(event: PageTransitionEvent) {
      if (event.persisted) void resume();
    }
    const unsubscribe = subscribeAdminLogout(suspend);
    document.addEventListener("visibilitychange", visibility);
    window.addEventListener("pagehide", suspend);
    window.addEventListener("pageshow", restore);
    window.addEventListener("focus", resume);
    if (document.hidden) suspend();
    return () => {
      active = false;
      unsubscribe();
      document.removeEventListener("visibilitychange", visibility);
      window.removeEventListener("pagehide", suspend);
      window.removeEventListener("pageshow", restore);
      window.removeEventListener("focus", resume);
    };
  }
  return { subscribe, read: () => snapshot };
}

export function WeatherLogSession({ children, verify }: { children: ReactNode; verify: () => Promise<boolean> }) {
  const session = useMemo(() => logSession(verify), [verify]);
  const { phase, revision } = useSyncExternalStore(session.subscribe, session.read, session.read);
  if (phase === "checking") return <p role="status">로그 조회 권한 확인 중…</p>;
  if (phase === "locked") return <p role="status">로그 조회 권한을 다시 확인해 주세요.{" "}
    <Link className="text-kt-brand underline" href="/login">로그인</Link>
  </p>;
  return <Fragment key={revision}>{children}</Fragment>;
}

type Props = { live: WeatherLive; enabled: ReadonlySet<string> };

// 같은 세션에서 권한이 바뀌어도 상세와 구독을 함께 비운다.
export function WeatherLogPanel(props: Props) {
  if (!props.enabled.has("logs")) return null;
  const key = JSON.stringify([
    [...props.enabled].sort(), props.live.enabled, [...props.live.topics].sort(),
  ]);
  return <LogMode key={key} {...props} />;
}

function LogMode({ live, enabled }: Props) {
  const [tail, setTail] = useState(false);
  const canTail = live.enabled && live.topics.includes("log.tail");
  return <div className="grid min-w-0 gap-3">
    <div className="flex flex-wrap items-center gap-3">
      {canTail && <Button type="button"
        onClick={() => setTail((active) => !active)}>
        {tail ? "기간별 로그 검색으로 돌아가기" : "실시간 로그 보기"}
      </Button>}
      <Link className="text-kt-brand underline" href={opsHref("timeline")}>요청 ID 별도 조회</Link>
      {!tail && <details className="text-sm text-text-secondary">
        <summary className="cursor-pointer">검색 범위</summary>
        <p>실행·감사·요청은 INFO 수준입니다. 검색 한도에 도달하면 현재 페이지가 비어 있어도 다음 페이지에서 검색을 이어갈 수 있습니다.</p>
      </details>}
    </div>
    {canTail && tail
      ? <WeatherLogs enabled={enabled} live={live} />
      : <OpsLogConsole loadLogs={loadWeatherLogs} loadTimeline={loadWeatherTimeline}
          requestNote="일반 조회 요청은 일부만 저장됩니다. 요청 타임라인은 종류별로 최신 100건까지 표시합니다." />}
  </div>;
}
