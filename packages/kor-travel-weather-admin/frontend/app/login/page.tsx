import type { Metadata } from "next";

import { LoginForm } from "@/components/login-form";
import { sanitizeLocalPath } from "@/lib/navigation";

export const metadata: Metadata = {
  title: "로그인",
};

type SearchParams = Promise<Record<string, string | string[] | undefined>>;

/** 이미 로그인한 사용자는 `proxy.ts`가 화면을 만들기 전에 원래 가려던 곳으로 보낸다. */
export default async function LoginPage({ searchParams }: { searchParams?: SearchParams }) {
  const params = (await searchParams) ?? {};
  return <LoginForm nextPath={sanitizeLocalPath(typeof params.next === "string" ? params.next : undefined)} />;
}
