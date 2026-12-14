"use client";

import { notificationProps } from "@kor-travel/ui/notifications";
import { Toaster as Sonner, type ToasterProps } from "sonner";

export function Toaster({ toastOptions, ...props }: ToasterProps) {
  return <Sonner {...notificationProps(toastOptions)} {...props} />;
}
