import { createDetailList } from "@kor-travel/ui/detail-list";
import { CopyButton } from "@/components/copy-button";
import { NULL_GLYPH } from "@kor-travel/ui/admin-format";
import Link from "next/link";
import { HelpTip } from "@/components/help-tip";
export const DetailList = createDetailList({ CopyButton, NULL_GLYPH, Link, HelpTip });
export type { DetailItem, DetailListProps } from "@kor-travel/ui/detail-list";
