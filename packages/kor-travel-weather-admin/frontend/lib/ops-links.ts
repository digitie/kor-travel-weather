import { isValidRequestId } from "@kor-travel/ui/ops";

import { opsHref } from "@/lib/ops-client";

export const links = {
  requestHref: (id: string) => opsHref("timeline", id),
  runHref: (id: string) => opsHref("dagster", "runs", id),
  callHref: (id: string) => opsHref("calls", id),
};

export function visibleLinks(enabled: ReadonlySet<string>) {
  return {
    requestHref: enabled.has("logs") ? (id: string) => isValidRequestId(id) ? links.requestHref(id) : null : undefined,
    runHref: enabled.has("dagster") ? links.runHref : undefined,
    callHref: enabled.has("calls") && enabled.has("logs") ? links.callHref : undefined,
  };
}
