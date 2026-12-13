"use client";

import { OpsLogConsole } from "@kor-travel/ui/ops";
import { Button } from "@kor-travel/ui/primitives";
import Link from "next/link";
import { useState } from "react";

import { WeatherLogs } from "@/components/weather-ops-explorers";
import type { WeatherLive } from "@/components/weather-ops-live";
import { opsHref } from "@/lib/ops-client";
import { loadWeatherLogs, loadWeatherTimeline } from "@/lib/ops-log-adapter";

type Props = { live: WeatherLive; enabled: ReadonlySet<string> };

// 로그인과 로그아웃은 문서를 교체한다. 같은 세션에서 권한이 바뀌어도 상세와 구독을 함께 비운다.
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
