import { createJsonViewer } from "@kor-travel/ui/json-viewer";
import { CopyButton } from "@/components/copy-button";
import { NULL_GLYPH } from "@/lib/format";
export const JsonViewer = createJsonViewer({ CopyButton, NULL_GLYPH });
export type { JsonViewerProps } from "@kor-travel/ui/json-viewer";
