import { createStatStrip } from "@kor-travel/ui/stat-strip";
import Link from "next/link";
import { HelpTip } from "@/components/help-tip";
import { formatCount } from "@kor-travel/ui/admin-format";
export const StatStrip = createStatStrip({ Link, HelpTip, formatCount });
export type { StatStripItem, StatStripProps } from "@kor-travel/ui/stat-strip";
