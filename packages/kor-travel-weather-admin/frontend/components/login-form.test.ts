// SPDX-License-Identifier: GPL-3.0-or-later
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, test } from "vitest";

import { LoginForm } from "./login-form";

// 서버 렌더와 최초 hydration 동안 입력·제출은 native disabled다.
// client handler가 준비되기 전의 클릭·Enter가 기본 POST /login으로 새지 않게 한다.
// 활성화(effect)는 브라우저에서만 일어나므로 여기서는 Weather 래퍼의 SSR 결과만 고정한다.
function slotTag(html: string, slot: string): string {
  return html.match(new RegExp(`<(?:input|button)[^>]*data-slot="${slot}"[^>]*>`))?.[0] ?? "";
}

test("Weather 로그인 화면의 서버 렌더는 hydration 전까지 입력과 제출을 닫는다", () => {
  const html = renderToStaticMarkup(createElement(LoginForm, { nextPath: "/weather" }));
  expect(html.match(/<main\b/g)).toHaveLength(1);
  expect(html).toMatch(/<main\b[^>]*data-kt-surface/);
  // 이 class는 공용 토큰과 서로를 가리켜 구분선 색을 비운다. 색은 :root가 정한다.
  expect(html).not.toContain("map-common-surface");
  expect(html).toContain('data-testid="weather-common-login"');
  expect(html).toContain('data-kt-service="weather"');
  expect(html).toContain("기상 데이터 수집·복구 관리");
  expect(html.split("Weather Scraper Admin UI · 내부 전용 콘솔")).toHaveLength(2);
  for (const slot of ["login-username", "login-password", "login-submit"]) {
    expect(slotTag(html, slot), slot).toMatch(/\sdisabled=""/);
  }
  // 기본 아이디와 이름·자동완성 계약은 그대로다.
  expect(slotTag(html, "login-username")).toContain('value="admin"');
  expect(slotTag(html, "login-username")).toContain('name="username"');
  expect(slotTag(html, "login-password")).toMatch(/autocomplete="current-password"/i);
});
