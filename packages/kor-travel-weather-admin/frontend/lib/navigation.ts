import { createLoginPathSanitizer } from "@kor-travel/ui/navigation";

export const sanitizeLocalPath = createLoginPathSanitizer({ trim: true, maxLength: 500 });
