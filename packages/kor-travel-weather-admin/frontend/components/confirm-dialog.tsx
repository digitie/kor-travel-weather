"use client";
import { Button } from "@/components/ui/button";
import { createConfirmDialog } from "@kor-travel/ui/confirm-dialog";
export const { ConfirmDialogProvider, useConfirm } = createConfirmDialog(
  Button,
  process.env.NODE_ENV === "production",
);
export type { ConfirmFn, ConfirmOptions, ConfirmVerbLabel } from "@kor-travel/ui/confirm-dialog";
