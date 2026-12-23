import { createAdminLogoutHandler } from "@kor-travel/ui/admin-auth";

import { adminAuth } from "@/lib/admin-auth";

export const POST = createAdminLogoutHandler(adminAuth);
