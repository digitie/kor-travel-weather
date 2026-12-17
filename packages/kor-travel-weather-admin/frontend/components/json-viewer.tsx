import { createJsonViewer } from "@kor-travel/ui/json-viewer";
import { CopyButton } from "@/components/copy-button";
import { NULL_GLYPH } from "@kor-travel/ui/admin-format";
export const JsonViewer = createJsonViewer({ CopyButton, NULL_GLYPH });
export type { JsonViewerProps } from "@kor-travel/ui/json-viewer";
