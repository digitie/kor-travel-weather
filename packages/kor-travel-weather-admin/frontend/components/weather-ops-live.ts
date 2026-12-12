"use client";

import { useOpsLive, type OpsLiveEvent, type OpsLiveResume, type OpsLiveSubscription } from "@kor-travel/ui/ops";

import { getOpsTicket, pollOps } from "@/lib/ops-client";

export type WeatherLive = { enabled: boolean; topics: string[]; url: string | null };

export function useWeatherLive(
  live: WeatherLive,
  subs: readonly OpsLiveSubscription[],
  onEvent: (name: string, event: OpsLiveEvent) => void,
  onReset: (name: string, reason: string, resume: OpsLiveResume) => void,
) {
  const topics = new Set(live.topics);
  const selected = subs.filter((sub) => topics.has(sub.topic));
  const common = { enabled: live.enabled && selected.length > 0, subs: selected, onEvent, onReset, poll: pollOps };
  return useOpsLive(live.url
    ? { ...common, url: live.url, getTicket: getOpsTicket }
    : { ...common, transport: "polling" });
}
