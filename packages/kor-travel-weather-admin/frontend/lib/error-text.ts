// SPDX-License-Identifier: GPL-3.0-or-later
import { withRequestId } from "@kor-travel/ui/request-id";

/**
 * 화면에 보일 오류 문구. 서버 응답의 요청 번호가 있으면 끝에 붙인다.
 * 보일 때는 공용 `ErrorText`가 문구와 번호를 나눠 그린다.
 */
export function errorText(reason: unknown, fallback: string): string {
  return failureText(reason instanceof Error && reason.message ? reason.message : fallback, reason);
}

/** 정해 둔 문구를 보이는 자리에서 쓴다. 서버의 문구는 버리고 요청 번호만 붙인다. */
export function failureText(message: string, reason: unknown): string {
  return withRequestId(message, errorRequestId(reason));
}

/** 오류가 지닌 요청 번호. 응답을 받지 못한 오류에는 없다. */
export function errorRequestId(reason: unknown): string | null {
  return reason instanceof Error && "requestId" in reason && typeof reason.requestId === "string" ? reason.requestId : null;
}
