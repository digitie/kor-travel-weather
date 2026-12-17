// SPDX-License-Identifier: GPL-3.0-or-later
import { permanentRedirect } from "next/navigation";

/** 예전 "API 키 설정" 경로. provider 키 상태·쓰기·삭제는 공용 설정 화면(`/settings`)으로 옮겼다. */
export default function ProviderSettingsRedirect() {
  permanentRedirect("/settings");
}
