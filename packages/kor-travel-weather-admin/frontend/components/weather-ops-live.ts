"use client";

import { getOpsTicket, invalidateOpsSession, pollOps } from "@/lib/ops-client";

export type WeatherLive = { enabled: boolean; topics: ReadonlySet<string>; url: string | null };

export function weatherConnection({ url }: WeatherLive) {
  return { url, getTicket: getOpsTicket, poll: pollOps, onDenied: invalidateOpsSession };
}
