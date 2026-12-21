"use client";

import { useErrorRecovery } from "@kor-travel/ui/error-recovery";
import { redactText } from "@kor-travel/ui/ops";

import { Button } from "@/components/ui/button";
import { errorRecovery } from "@/lib/error-recovery";

import { createAppErrorPanel } from "@kor-travel/ui/app-error-panel";
export const AppErrorPanel = createAppErrorPanel({
  Button,
  useRecovery(error, reset) {
    const recovery = useErrorRecovery(error, reset, errorRecovery);
    // 복구 판정은 원본을 쓰고 접힌 상세 영역에도 가린 내용만 렌더링한다.
    return { ...recovery, details: redactText(recovery.details) };
  },
});
