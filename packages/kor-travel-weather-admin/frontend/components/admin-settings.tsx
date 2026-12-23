// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { AdminPasswordSection, SettingsWorkspace, AuthEventSection, SettingsBoundary, SecretSettingsForm, providerKeyField } from "@kor-travel/ui/settings";
import { useQuery, useQueryClient, type UseQueryResult } from "@tanstack/react-query";
import { RotateCcwIcon } from "lucide-react";

import { AdminShell } from "@/components/admin-shell";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useSettingsSession } from "@/components/settings-session";
import {
  PROVIDER_KEYS_ANCHOR,
  providerKeyErrorMessage,
  providerKeyReadOnlyReason,
  toAuthEventRows,
} from "@/lib/admin-settings";
import { getAdminSettings, getAuthEvents, updateAdminSettings, type AdminSettings, type AuthEventRecord } from "@/lib/api";

/** 관리자 "설정": provider 키 상태·쓰기와 로그인 기록. 공용 설정 구역(`@kor-travel/ui/settings`)을 쓴다. */
export function AdminSettingsView({ view }: { view?: "audit" | "credentials" } = {}) {
  const client = useQueryClient();
  const access = useSettingsSession();
  const { sessionKey, isAdmin } = access;
  const settingsKey = ["weather-admin", "settings", sessionKey] as const;
  const settings = useQuery({
    queryKey: settingsKey,
    enabled: sessionKey !== null && view !== "audit",
    queryFn: async () => (await getAdminSettings()).data,
    retry: false,
    gcTime: 0,
  });
  const authEvents = useQuery({
    queryKey: ["weather-admin", "auth-events", sessionKey],
    queryFn: async () => ({ sessionKey, rows: (await getAuthEvents(50)).data }),
    enabled: view !== "credentials" && isAdmin,
    retry: false,
    gcTime: 0,
  });
  async function save(changes: Record<string, string | null>) {
    if (!isAdmin || !access.isCurrent()) throw new Error("세션이 만료되었습니다.");
    const updated = (await updateAdminSettings({ provider_keys: changes })).data;
    if (access.isCurrent()) client.setQueryData<AdminSettings>(settingsKey, updated);
  }

  return (
    <AdminShell
      title={view === "audit" ? "로그인·관리자 감사" : view === "credentials" ? "비밀번호·키" : "설정"}
      description={view === "audit" ? "관리 화면 로그인·로그아웃 기록" : "제공기관 API 키와 관리자 계정 설정"}
      actions={
        <Button
          type="button"
          variant="outline"
          disabled={!sessionKey}
          loading={view === "audit" ? authEvents.isFetching : settings.isFetching}
          onClick={() => {
            if (!access.isCurrent()) return;
            if (view !== "audit") void settings.refetch();
            if (view !== "credentials" && isAdmin) void authEvents.refetch();
          }}
        >
          <RotateCcwIcon data-icon="inline-start" />
          <span className="max-sm:sr-only">새로고침</span>
        </Button>
      }
    >
      <SettingsBoundary sessionKey={sessionKey} state={access.state}
        errorFallback={<Button variant="outline" onClick={() => void access.retry()}>권한 확인 다시 시도</Button>}>
        <SettingsWorkspace sections={{
          providers: view !== "audit" && (
            <ProviderFields access={access} settings={settings} save={save} />
          ),
          credentials: view !== "audit" && isAdmin && (
            <div onSubmitCapture={access.guardPasswordSubmit}>
              <AdminPasswordSection sessionKey={sessionKey} />
            </div>
          ),
          audit: view !== "credentials" && (isAdmin
            ? <LoginHistory sessionKey={sessionKey} query={authEvents} />
            : view === "audit" ? <p role="status">로그인 기록은 관리자만 볼 수 있습니다.</p> : null),
        }} />
      </SettingsBoundary>
    </AdminShell>
  );
}

function LoginHistory({ sessionKey, query }: {
  sessionKey: string | null;
  query: UseQueryResult<{ sessionKey: string | null; rows: AuthEventRecord[] }>;
}) {
  const retry = () => void query.refetch();
  return (
    <SettingsBoundary sessionKey={sessionKey} state={query.isError && !query.data ? "error" : "ready"}
      errorMessage="로그인 기록을 불러오지 못했습니다." onRetry={retry}>
      <AuthEventSection sessionKey={sessionKey} rowsSessionKey={query.data?.sessionKey ?? null}
        title="로그인 기록" description="관리 화면 로그인·로그아웃 최근 50건(최신순, KST)"
        rows={toAuthEventRows(query.data?.rows)}
        loading={query.isFetching} error={query.isError} onRetry={retry} />
    </SettingsBoundary>
  );
}

function ProviderFields({ access, settings, save }: {
  access: ReturnType<typeof useSettingsSession>;
  settings: UseQueryResult<AdminSettings>;
  save: (changes: Record<string, string | null>) => Promise<void>;
}) {
  const { sessionKey, isAdmin } = access;
  const readOnlyReason = providerKeyReadOnlyReason(settings.data, isAdmin);

  return (
    <SettingsBoundary sessionKey={sessionKey} state={settings.data ? "ready" : settings.isError ? "error" : "loading"}
      onRetry={() => void settings.refetch()}>
      {settings.isError && settings.data ? (
        <Alert variant="destructive">
          <AlertDescription>설정을 새로 불러오지 못했습니다. 이전 정보를 표시합니다.</AlertDescription>
        </Alert>
      ) : null}
      {settings.data ? (
        <div id={PROVIDER_KEYS_ANCHOR}>
          <SecretSettingsForm
            title="제공기관 API 키"
            description="입력한 키는 암호화해 저장하고 다시 보여 주지 않습니다. 저장한 키가 환경 변수보다 우선하며 다음 수집 실행부터 반영됩니다."
            fields={settings.data.provider_keys.map(providerKeyField)}
            canEdit={readOnlyReason === null}
            readOnlyNotice={readOnlyReason ?? undefined}
            onSave={save}
            // 암호화 키가 없거나 풀 수 없는 값도 관리자는 지울 수 있다.
            onClear={isAdmin ? (key) => save({ [key]: null }) : undefined}
            errorMessage={providerKeyErrorMessage}
          />
        </div>
      ) : null}
    </SettingsBoundary>
  );
}
