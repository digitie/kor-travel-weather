import { createStatusBadges } from "@kor-travel/ui/status-badge";
import { Badge } from "@/components/ui/badge";
import { toneBadgeVariant } from "@/components/status-badge-variants";
import { NULL_GLYPH } from "@kor-travel/ui/admin-format";
import { httpStatusTone, statusLabel, toneFor } from "@/lib/status-label";
import { cn } from "@kor-travel/ui/utils";
export const { StatusBadge, LevelBadge, SeverityBadge, HttpStatusBadge, LiveBadge } =
  createStatusBadges({
    cn,
    NULL_GLYPH,
    toneFor,
    httpStatusTone,
    statusLabel,
    Badge: ({ statusTone, ...props }) => (
      <Badge variant={toneBadgeVariant(statusTone)} {...props} />
    ),
  });
