"use client";

import { createFormFields } from "@kor-travel/ui/shared-fields";
import { HelpTip } from "@/components/help-tip";
import { FieldMessage } from "./field";
import { Input } from "./input";

export { describedBy, requiredFieldAriaLabel, useFieldIds } from "@kor-travel/ui/shared-fields";
export type { FieldShellProps } from "@kor-travel/ui/shared-fields";

export const { FormField, FormSelect, FormTextArea } = createFormFields({
  Input,
  HelpTip,
  FieldMessage,
});
