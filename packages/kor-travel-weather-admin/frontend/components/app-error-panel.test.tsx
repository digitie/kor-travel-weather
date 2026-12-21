import { renderToStaticMarkup } from "react-dom/server";
import { expect, it } from "vitest";
import { AppErrorPanel } from "./app-error-panel";

it("접힌 오류 정보에도 메시지와 스택의 토큰 원문을 넣지 않는다", () => {
  const error = new Error("화면 오류 token=demo-message");
  error.stack = "trace token=demo-stack";
  const html = renderToStaticMarkup(<AppErrorPanel error={error} standalone />);
  expect(html).toContain("화면 오류 token=[REDACTED]");
  expect(html).toContain("trace token=[REDACTED]");
  expect(html).not.toContain("demo-");
  expect(error.message).toContain("demo-message");
});
