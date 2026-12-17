"use client";

import {
  MultiFilterCombobox as SharedFilter,
  type MultiFilterComboboxProps,
} from "@kor-travel/ui/filter-combobox";
import { Input } from "@/components/ui/input";
import { uniqueSorted } from "@kor-travel/ui/admin-lists";

export function MultiFilterCombobox(props: MultiFilterComboboxProps) {
  return <SharedFilter {...props} Input={Input} normalize={uniqueSorted} />;
}
