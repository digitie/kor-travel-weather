"use client";
// Hallmark · genre: editorial-utilitarian · macrostructure: Rail-Workbench · design-system: design.md · designed-as-app

import { createPaginationBar } from "@kor-travel/ui/pagination-bar";

import { Button } from "@/components/ui/button";
import { NULL_GLYPH, formatCount } from "@kor-travel/ui/admin-format";
import { cn } from "@kor-travel/ui/utils";

export const { CursorPager, OffsetPager } = createPaginationBar({
  Button,
  cn,
  formatCount,
  nullGlyph: NULL_GLYPH,
});

export type { CursorPagerProps, OffsetPagerProps } from "@kor-travel/ui/pagination-bar";
