"use client";

import { useErrorRecovery } from "@kor-travel/ui/error-recovery";

import { Button } from "@/components/ui/button";
import { errorRecovery } from "@/lib/error-recovery";

import { createAppErrorPanel } from "@kor-travel/ui/app-error-panel";
export const AppErrorPanel = createAppErrorPanel({
  Button,
  useRecovery(error, reset) {
    return useErrorRecovery(error, reset, errorRecovery);
  },
});
