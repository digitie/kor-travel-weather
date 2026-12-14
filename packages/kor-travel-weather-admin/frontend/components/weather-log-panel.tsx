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

export function WeatherLogPanel({ live, enabled }: Props) {
  const [tail, setTail] = useState(false);
  const canTail = live.enabled && live.topics.includes("log.tail");
  return <div className="grid min-w-0 gap-3">
    <div className="flex flex-wrap items-center gap-3">
      {canTail && <Button type="button"
        onClick={() => setTail((active) => !active)}>
        {tail ? "기간별 로그 검색으로 돌아가기" : "실시간 로그 보기"}
      </Button>}
      <Link className="text-kt-brand underline" href={opsHref("timeline")}>요청 ID 별도 조회</Link>
    </div>
    {canTail && tail
      ? <WeatherLogs enabled={enabled} live={live} />
      : <OpsLogConsole loadLogs={loadWeatherLogs} loadTimeline={loadWeatherTimeline}
          scopeNote="실행·감사·요청은 INFO 수준입니다. 요청 타임라인은 종류별로 최신 100건까지 표시합니다."
          requestNote="일반 조회 요청은 일부만 저장됩니다." />}
  </div>;
}
