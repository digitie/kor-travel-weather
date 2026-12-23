import { createAdminLoginHandler } from "@kor-travel/ui/admin-auth";

import { adminAuth, loginLimit } from "@/lib/admin-auth";
import { sanitizeLocalPath } from "@/lib/navigation";
import { verifyAdminLoginPassword } from "@/lib/password-rotation";

export const POST = createAdminLoginHandler({
  ...adminAuth, limit: loginLimit, verifyPassword: verifyAdminLoginPassword, sanitizeNext: sanitizeLocalPath,
});
