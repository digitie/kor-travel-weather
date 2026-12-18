// SPDX-License-Identifier: GPL-3.0-or-later
// 설정 API 응답을 공용 설정 구역(`@kor-travel/ui/settings`)의 입력 모양으로 바꾸는 어댑터.
import type { AuthEventRow, SecretFieldSpec, SecretStatus } from "@kor-travel/ui/settings";

import type { AdminSettings, AuthEventRecord, ProviderKeySetting } from "@/lib/api";

export const SOURCE_LABELS: Record<ProviderKeySetting["source"], string> = {
  db: "관리 화면에서 저장",
  env: "환경 변수",
  none: "미설정",
};

/**
 * API hint(`***` + 저장한 끝 4자, 짧은 키는 `***`)를 공용 `SecretStatus` hint(끝 4자)로 바꾼다.
 * 끝자리를 보이지 않는 짧은 키는 hint 없이 설정 여부만 보인다. 저장한 값을 읽을 수 없으면
 * `error`를 넘긴다 — 공용 폼이 그 칸을 읽기 전용으로 두고 이유를 보이며 저장에서 뺀다.
 */
export function toSecretStatus(
  setting: Pick<ProviderKeySetting, "configured" | "hint" | "error">,
): SecretStatus {
  const hint = setting.configured ? setting.hint?.replace(/^\*+/, "").trim() : "";
  const status: SecretStatus = { configured: setting.configured, hint: hint || null };
  if (setting.configured && setting.error) status.error = setting.error;
  return status;
}

export type ProviderKeyEntry = ProviderKeySetting & { key: string };

/** 응답 순서(서버의 허용 목록 순서)를 유지한 provider 키 목록. */
export function providerKeyEntries(settings: AdminSettings | null | undefined): ProviderKeyEntry[] {
  return Object.entries(settings?.provider_keys ?? {}).map(([key, value]) => ({ ...value, key }));
}

export function secretFieldSpecs(entries: readonly ProviderKeyEntry[]): SecretFieldSpec[] {
  return entries.map((entry) => ({
    key: entry.key,
    label: entry.label,
    description: `${SOURCE_LABELS[entry.source]} · 환경 변수 ${entry.env_var}`,
    status: toSecretStatus(entry),
  }));
}

/** 쓰기 불가 사유. null이면 쓸 수 있다. 역할 판정 전에도 쓰기를 열지 않는다. */
export function providerKeyReadOnlyReason(
  settings: AdminSettings | null | undefined,
  isAdmin: boolean,
): string | null {
  if (!isAdmin) return "관리자만 변경할 수 있습니다.";
  if (settings && !settings.writable) {
    return "암호화 키(KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY)가 없어 환경 변수로만 관리합니다.";
  }
  return null;
}

export function toAuthEventRows(records: readonly AuthEventRecord[] | null | undefined): AuthEventRow[] {
  return (records ?? []).map((record) => ({
    id: String(record.id),
    at: record.at,
    type: record.type,
    outcome: record.outcome,
    username: record.username ?? null,
    reason: record.reason ?? null,
    client: record.client ?? null,
  }));
}

/** 데이터셋 화면 등에서 특정 키 행으로 이동할 때 쓰는 anchor id. */
export function providerKeyAnchor(key: string): string {
  return `provider-key-${key}`;
}
