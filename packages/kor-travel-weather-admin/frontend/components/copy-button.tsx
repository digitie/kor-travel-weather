"use client";
import { toast } from "sonner";
import { createCopyButton } from "@kor-travel/ui/copy-button";
export const CopyButton = createCopyButton(toast);
export type { CopyButtonProps } from "@kor-travel/ui/copy-button";
