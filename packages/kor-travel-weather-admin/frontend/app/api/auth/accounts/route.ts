import { createAdminAccountsHandler } from "@kor-travel/ui/admin-accounts";

import { adminAuth, loginLimit } from "@/lib/admin-auth";
import { adminAccounts } from "@/lib/password-rotation";

const handle = createAdminAccountsHandler({ ...adminAuth, accounts: adminAccounts, limit: loginLimit });

export { handle as GET, handle as POST };
