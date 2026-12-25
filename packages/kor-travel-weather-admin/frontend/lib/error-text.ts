// SPDX-License-Identifier: GPL-3.0-or-later
import { withRequestId } from "@kor-travel/ui/request-id";

/**
 * 화면에 보일 오류 문구. 서버 응답의 요청 번호가 있으면 끝에 붙인다.
 * 보일 때는 공용 `ErrorText`가 문구와 번호를 나눠 그린다.
 */
export function errorText(reason: unknown, fallback: string): string {
  if (!(reason instanceof Error) || !reason.message) return fallback;
  const id = "requestId" in reason && typeof reason.requestId === "string" ? reason.requestId : null;
  return withRequestId(reason.message, id);
}
