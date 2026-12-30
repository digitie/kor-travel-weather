/**
 * Next.js 16 App Router 루트 레이아웃 — kor-travel-map admin `src/app/layout.tsx`와 같은 구조.
 *
 * - 셸(components/admin-shell.tsx → @kor-travel/ui AdminShell)은 페이지마다 감싼다. 로그인 화면은 셸 없이 렌더한다.
 * - 서체: 본문/UI = Pretendard Variable(@kor-travel/tokens/font.css), mono = Geist Mono(next/font).
 */

import type { Metadata } from "next";
import { Geist_Mono } from "next/font/google";
import type { ReactNode } from "react";

import { BackDismissRoot } from "@kor-travel/ui/back-dismiss";

import { ConfirmDialogProvider } from "@/components/confirm-dialog";
import { DrawerFocusProvider } from "@/components/weather-ops-menu";
import { Toaster } from "@/components/ui/sonner";
import { cn } from "@kor-travel/ui/utils";
import { AppQueryClientProvider } from "@/providers/query-client-provider";

import "@kor-travel/tokens/font.css";
import "./globals.css";

const geistMono = Geist_Mono({
  subsets: ["latin"],
  variable: "--font-geist-mono",
});

export const metadata: Metadata = {
  // 관리 화면의 탭 제목은 공용 AdminShell이 "날씨 - <페이지>"로 맞춘다. 이 값은 로그인처럼 셸이 없는 화면에 쓴다.
  title: "날씨",
  description: "날씨 데이터 운영·수집 관리 화면",
};

interface RootLayoutProps {
  children: ReactNode;
}

export default function RootLayout({ children }: RootLayoutProps) {
  return (
    <html lang="ko" className={cn("font-sans", geistMono.variable)}>
      <body>
        <BackDismissRoot />
        <AppQueryClientProvider>
          <DrawerFocusProvider>
            <ConfirmDialogProvider>{children}</ConfirmDialogProvider>
          </DrawerFocusProvider>
          <Toaster position="top-right" />
        </AppQueryClientProvider>
      </body>
    </html>
  );
}
