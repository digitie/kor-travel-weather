"use client";

import { AddressRefreshPanel } from "@kor-travel/ui/address-refresh";
import { dagsterRunUrl } from "@/lib/dagster-scope";
import styles from "./address-refresh.module.css";

export function AddressRefresh() {
  return <AddressRefreshPanel runHref={dagsterRunUrl} className={styles.panel} />;
}
