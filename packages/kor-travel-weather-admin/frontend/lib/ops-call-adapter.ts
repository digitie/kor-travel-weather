import type { CallExplorerProps, OpsMeta } from "@kor-travel/ui/ops";
import { z } from "zod";

import { opsPath, opsQuery, readOps } from "@/lib/ops-client";

const timestamp = z.iso.datetime({ offset: true });
const identifier = z.string().regex(/^[A-Za-z0-9_:.~-]{1,200}$/).refine((id) => id !== "." && id !== "..");
const callId = identifier.refine((id) => id !== "inbound" && id !== "outbound");
const count = z.int().nonnegative();
const target = z.union([z.string().regex(/^[A-Za-z0-9_.-]{1,200}$/), z.literal("[REDACTED]")]);
const method = z.string().regex(/^[A-Za-z0-9!#$%&'*+.^_`|~-]+$/);
const status = z.int().min(100).max(599);

const targets = z.array(z.object({
  target, calls: count, errors: count, p95_ms: count.nullish(), last_call_at: timestamp.nullish(),
  quota: z.object({ used: count, limit: count, resets_at: timestamp.nullish() }).nullish(),
  quota_exhausted: z.boolean().optional(),
}).refine((row) => row.errors <= row.calls)).max(200);

// Common은 표에 전달한 행 전체를 JSON으로도 제공한다. 허용한 열만 남기고 과거 URL도 폐기한다.
const call = z.object({
  call_id: callId, direction: z.literal("outbound").optional(), target, method,
  operation: z.string().nullish(), status: status.nullish(), result_code: z.string().nullish(),
  duration_ms: count, attempt: z.int().positive().optional(), error_class: z.string().nullish(),
  started_at: timestamp, ended_at: timestamp, request_id: identifier.nullish(), run_id: identifier.nullish(),
}).transform((row) => ({ ...row, url: "[REDACTED]" }));

const request = z.object({
  at: timestamp, request_log_id: identifier, request_id: identifier, method, status, duration_ms: count,
  route: z.string().transform((value) =>
    /^\/(?!\/)/.test(value) && !value.includes("\\") ? value.split(/[?#]/, 1)[0] : "<unmatched>"),
  error_code: z.string().nullish(),
});

function sources(meta: OpsMeta, size: number) {
  if (!size && meta.sources?.some((source) => source.status !== "ok")) {
    throw new Error("호출 원천을 확인할 수 없습니다.");
  }
  return meta.sources;
}

export const fetchOutbound: CallExplorerProps["fetchOutbound"] = async (signal) => {
  // Weather의 SQL은 generated_at을 우측 경계로 사용한다. 브라우저 시각으로 대체하지 않는다.
  const hours = 24;
  const { data, meta } = await readOps<{ items: unknown }>(opsQuery("calls/outbound", { hours }), signal);
  const rows = targets.parse(data.items);
  const end = timestamp.parse(meta.generated_at);
  return {
    data: { targets: rows, window_from: new Date(Date.parse(end) - hours * 3_600_000).toISOString(), window_to: end },
    sources: sources(meta, rows.length),
  };
};

async function loadPage<T>(path: string, schema: z.ZodType<T>, signal: AbortSignal) {
  const { data, meta } = await readOps<{ items: unknown }>(path, signal);
  const items = z.array(schema).parse(data.items);
  const page = z.object({ page_size: z.int().positive(), next_cursor: z.string().min(1).nullish() }).parse(meta.page);
  return { items, sources: sources(meta, items.length), nextCursor: page.next_cursor ?? null };
}

export const fetchCalls: NonNullable<CallExplorerProps["fetchCalls"]> = ({ filters, cursor, pageSize }, signal) =>
  loadPage(opsQuery("calls", { target: filters.target, cursor, page_size: pageSize }), call, signal);

export const fetchInbound: NonNullable<CallExplorerProps["fetchInbound"]> = ({ cursor, pageSize }, signal) =>
  loadPage(opsQuery("calls/inbound", { cursor, page_size: pageSize }), request, signal);

export async function loadWeatherCall(id: string, signal: AbortSignal) {
  const { data, meta } = await readOps<unknown>(opsPath("calls", callId.parse(id)), signal);
  const row = call.parse(data);
  if (row.call_id !== id) throw new Error("호출 ID가 일치하지 않습니다.");
  return { row, sources: meta.sources };
}
