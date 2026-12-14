import { renderToStaticMarkup } from "react-dom/server";
import { expect, it } from "vitest";
import { FormField, FormSelect, FormTextArea } from "./form-field";

it("공통 필드에서도 크기와 오류 설명, 메시지 공간을 유지한다", () => {
  const html = renderToStaticMarkup(
    <>
      <FormField id="key" label="키" required size="sm" hint="안내" error="확인 필요" />
      <FormSelect label="분류" reserveMessage={false} />
      <FormTextArea label="본문" readOnly />
    </>,
  );
  expect(html).toContain('aria-label="키"');
  expect(html).toContain('data-size="sm"');
  expect(html).toContain('aria-describedby="key-error"');
  expect(html).not.toContain("안내");
  expect(html).toContain('data-disabled="true"');
  expect(html.match(/data-slot="field-message"/g)).toHaveLength(2);
});
