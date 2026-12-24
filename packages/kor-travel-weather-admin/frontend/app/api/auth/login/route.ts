import { createAdminLoginHandler } from "@kor-travel/ui/admin-auth";

import { adminAuth, loginLimit } from "@/lib/admin-auth";
import { sanitizeLocalPath } from "@/lib/navigation";
import { adminAccounts, verifyAdminLoginPassword } from "@/lib/password-rotation";

export const POST = createAdminLoginHandler({
  ...adminAuth,
  multipleAccounts: true,
  limit: loginLimit,
  verifyPassword: verifyAdminLoginPassword,
  onLogin: (username) => adminAccounts().login.onLogin(username),
  sanitizeNext: sanitizeLocalPath,
});
