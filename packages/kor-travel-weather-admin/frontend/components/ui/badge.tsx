"use client";
import type { ComponentProps } from "react";
import { Badge as CommonBadge } from "@kor-travel/ui/badge";
import { badgeVariants, type BadgeVariant } from "./badge-variants";
import { cn } from "@kor-travel/ui/utils";
export type { BadgeVariant } from "./badge-variants";

/** common 상태 variant(ui 1.6.0). 나머지 variant는 Weather 레시피만 쓴다. */
const COMMON_STATUS = new Set<BadgeVariant>(["success", "warning", "info", "neutral"]);

/**
 * 상태 tone은 common `Badge` variant, 모양(높이 24px·모서리·글자)은 Weather 레시피다.
 * 높이는 common `size="md"`(24px, 표 행 밀도)와 같아 `data-size="md"`를 싣는다.
 */
export function Badge({
  variant = "default",
  className,
  ...props
}: Omit<ComponentProps<typeof CommonBadge>, "variant" | "size"> & {
  variant?: BadgeVariant;
}) {
  return (
    <CommonBadge
      variant={COMMON_STATUS.has(variant) ? variant : undefined}
      size="md"
      className={cn(badgeVariants({ variant }), className)}
      {...props}
    />
  );
}
