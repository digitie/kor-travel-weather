// SPDX-License-Identifier: GPL-3.0-or-later
// 설정 API 응답을 공용 설정 구역(`@kor-travel/ui/settings`)의 입력 모양으로 바꾸는 어댑터.
import type { AuthEventRow } from "@kor-travel/ui/settings";

import { ApiError, type AdminSettings, type AuthEventRecord } from "@/lib/api";
import { errorRequestId, failureText } from "@/lib/error-text";

/** 외부 API 키 구역의 anchor. 데이터셋 화면이 이리로 보낸다. */
export const PROVIDER_KEYS_ANCHOR = "provider-keys";

/** 쓰기 불가 사유. null이면 쓸 수 있다. 역할 판정 전에도 쓰기를 열지 않는다. */
export function providerKeyReadOnlyReason(
  settings: AdminSettings | null | undefined,
  isAdmin: boolean,
): string | null {
  if (!isAdmin) return "관리자만 변경할 수 있습니다.";
  if (settings && !settings.writable) {
    return "암호화 키(KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY)가 없어 새 값을 저장할 수 없습니다.";
  }
  return null;
}

const PROVIDER_KEY_ERRORS: Record<string, string> = {
  SECRET_KEY_MISSING: "암호화 키가 없어 저장할 수 없습니다.",
  INVALID_PROVIDER_KEY: "키의 형식이 맞지 않아 아무것도 바꾸지 않았습니다. 값을 확인하세요.",
  PROVIDER_KEYS_BUSY: "다른 요청이 키를 바꾸는 중입니다. 잠시 후 다시 시도하세요.",
  PROVIDER_KEYS_UNAVAILABLE: "저장소에 연결하지 못했습니다. 잠시 후 다시 시도하세요.",
};

/**
 * 아는 오류 코드는 정해 둔 문구로 바꾼다. 모르는 오류라도 요청 번호가 있으면 번호를 붙인 문구를 준다.
 * 둘 다 아니면 null이라 공용 기본 문구가 나온다.
 */
export function providerKeyErrorMessage(error: unknown): string | null {
  const known = error instanceof ApiError && error.code !== null ? PROVIDER_KEY_ERRORS[error.code] : undefined;
  if (!known && !errorRequestId(error)) return null;
  return failureText(known ?? "키를 바꾸지 못했습니다. 다시 시도해 주세요.", error);
}

const AUDIT_ACTIONS: Record<string, string> = {
  "location.create": "위치 추가",
  "location.update": "위치 수정",
  "location.enable": "위치 사용",
  "location.disable": "위치 사용 중지",
  "provider_key.set": "키 저장",
  "provider_key.clear": "키 삭제",
  "provider_key.rotate": "키 다시 암호화",
};

/** 모르는 작업은 이름을 그대로 보인다. */
export function auditActionLabel(action: string): string {
  return AUDIT_ACTIONS[action] ?? action;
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
