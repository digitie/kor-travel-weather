import { createAdminPasswordHandler } from "@kor-travel/ui/admin-auth";

import { originOptions } from "@/lib/origin";
import { adminAccounts } from "@/lib/password-rotation";
import { adminSession } from "@/lib/session";

/** 누구나 자기 비밀번호를 바꾼다. */
const handle = createAdminPasswordHandler({
  session: adminSession,
  origin: originOptions,
  canChangePassword: (username) => adminAccounts().password.canChangePassword(username),
  rotation: (username) => adminAccounts().password.rotation(username),
});

export { handle as GET, handle as POST };
