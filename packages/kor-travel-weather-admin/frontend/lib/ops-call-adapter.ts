import {
  createOpsCallAdapter, publicOpsCall,
  type OpsCallRecord, type OpsInboundRequestRecord, type OpsMeta, type OpsOutboundTargetStats,
} from "@kor-travel/ui/ops";
import { z } from "zod";

import { opsPath, opsQuery, readOps } from "@/lib/ops-client";

const timestamp = z.iso.datetime({ offset: true });
const identifier = z.string().regex(/^[A-Za-z0-9_:.~-]{1,200}$/).refine((id) => id !== "." && id !== "..");
const callId = identifier.refine((id) => id !== "inbound" && id !== "outbound");
const target = z.union([z.string().regex(/^[A-Za-z0-9_.-]{1,200}$/), z.literal("[REDACTED]")]);
const method = z.string().regex(/^[A-Za-z0-9!#$%&'*+.^_`|~-]+$/);

// Weather의 경로·식별자 제약을 먼저 적용하고 공용 어댑터가 공개 열만 남긴다.
const call = z.object({
  call_id: callId, target, method, started_at: timestamp, ended_at: timestamp,
  request_id: identifier.nullish(), run_id: identifier.nullish(),
});
const request = z.object({ request_log_id: identifier, request_id: identifier, method, at: timestamp });

function sources(meta: OpsMeta, size: number) {
  if (!size && meta.sources?.some((source) => source.status !== "ok")) {
    throw new Error("호출 원천을 확인할 수 없습니다.");
  }
  return meta.sources;
}

async function loadPage<T>(path: string, pageSize: number, signal: AbortSignal) {
  const { data, meta } = await readOps<{ items: T[] }>(path, signal);
  if (meta.page?.page_size !== pageSize) throw new Error("호출 페이지 크기가 일치하지 않습니다.");
  return { items: data.items, sources: sources(meta, data.items.length), nextCursor: meta.page.next_cursor ?? null };
}

const calls = createOpsCallAdapter({
  async fetchOutbound(signal) {
    // Weather의 SQL은 generated_at을 우측 경계로 사용한다.
    const hours = 24;
    const { data, meta } = await readOps<{ items: OpsOutboundTargetStats[] }>(opsQuery("calls/outbound", { hours }), signal);
    z.array(z.object({ target })).max(200).parse(data.items);
    const end = timestamp.parse(meta.generated_at);
    return {
      data: { targets: data.items, window_from: new Date(Date.parse(end) - hours * 3_600_000).toISOString(), window_to: end },
      sources: sources(meta, data.items.length),
    };
  },
  async fetchCalls({ filters, cursor, pageSize }, signal) {
    const path = opsQuery("calls", { target: filters.target, cursor, page_size: pageSize });
    const page = await loadPage<OpsCallRecord>(path, pageSize, signal);
    z.array(call).parse(page.items);
    return page;
  },
  async fetchInbound({ cursor, pageSize }, signal) {
    const path = opsQuery("calls/inbound", { cursor, page_size: pageSize });
    const page = await loadPage<OpsInboundRequestRecord>(path, pageSize, signal);
    z.array(request).parse(page.items);
    return page;
  },
});

export const fetchOutbound = calls.fetchOutbound;
export const fetchCalls = calls.fetchCalls!;
export const fetchInbound = calls.fetchInbound!;

export async function loadWeatherCall(id: string, signal: AbortSignal) {
  const { data, meta } = await readOps<OpsCallRecord>(opsPath("calls", callId.parse(id)), signal);
  if (call.parse(data).call_id !== id) throw new Error("호출 ID가 일치하지 않습니다.");
  return { row: publicOpsCall(data), sources: meta.sources };
}
