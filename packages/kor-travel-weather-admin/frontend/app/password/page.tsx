// SPDX-License-Identifier: GPL-3.0-or-later
import { AdminFirstPasswordPage } from "@kor-travel/ui/settings-accounts";
import type { Metadata } from "next";

import { LOGIN_BRAND } from "@/lib/admin-brand";

export const metadata: Metadata = { title: "새 비밀번호" };

/** 임시 비밀번호로 로그인한 계정이 먼저 오는 화면. 로그인해야 열린다. */
export default function PasswordPage() {
  return <AdminFirstPasswordPage {...LOGIN_BRAND} />;
}
