import { createAdminPasswordHandler } from "@kor-travel/ui/admin-auth";

import { hasRole } from "@/lib/admin-roles";
import { originOptions } from "@/lib/origin";
import { adminPasswordRotation } from "@/lib/password-rotation";
import { adminSession } from "@/lib/session";

const handle = createAdminPasswordHandler({
  session: adminSession,
  origin: originOptions,
  canChangePassword: () => hasRole("admin"),
  rotation: adminPasswordRotation,
});

export { handle as GET, handle as POST };
