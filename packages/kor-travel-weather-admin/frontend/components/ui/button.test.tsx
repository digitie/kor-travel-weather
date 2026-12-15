// SPDX-License-Identifier: GPL-3.0-or-later
// SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it } from "vitest";
import { Alert, AlertActions } from "./alert";
import { Button } from "./button";
import { buttonVariants } from "./button-variants";

it("서버에서 진행 표시와 링크 클래스를 만들고 알림의 중요도를 구분한다", () => {
  const html = renderToStaticMarkup(<Alert>
    <AlertActions><Button loading disabled className="w-full">갱신</Button></AlertActions>
    <a href="/weather" className={buttonVariants({ variant: "link" })}>날씨</a>
  </Alert>);
  expect(html).toContain('role="status"');
  expect(html).toContain('aria-live="polite"');
  expect(html).toContain('data-slot="alert-actions"');
  expect(html).toContain('data-slot="button-spinner"');
  expect(html).toContain('aria-busy="true"');
  expect(html).toContain("w-full");
  expect(html).toContain("hover:underline");
  expect(renderToStaticMarkup(<Alert variant="destructive" />)).toContain('aria-live="assertive"');
});
