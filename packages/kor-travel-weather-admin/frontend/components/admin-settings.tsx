// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { ExternalKeysScreen } from "@kor-travel/ui/public-api-keys";
import { ErrorText } from "@kor-travel/ui/request-id-note";
import { formatDateTime } from "@kor-travel/ui/admin-format";
import { AdminPasswordSection, SettingsWorkspace, AuthEventSection, SettingsBoundary, SettingsSection, SecretSettingsForm, providerKeyField } from "@kor-travel/ui/settings";
import { AdminAccountsSection, type AdminRoleOption } from "@kor-travel/ui/settings-accounts";
import { useIsFetching, useQuery, useQueryClient, type UseQueryResult } from "@tanstack/react-query";
import { RotateCcwIcon } from "lucide-react";

import { AdminShell } from "@/components/admin-shell";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useSettingsSession } from "@/components/settings-session";
import { failureText } from "@/lib/error-text";
import {
  auditActionLabel,
  PROVIDER_KEYS_ANCHOR,
  providerKeyErrorMessage,
  providerKeyReadOnlyReason,
  toAuthEventRows,
} from "@/lib/admin-settings";
import { externalKeyApi, getAdminSettings, getAuditEvents, getAuthEvents, updateAdminSettings, type AdminSettings, type AuditEventRecord, type AuthEventRecord } from "@/lib/api";

// 백엔드가 나눈 권한(`roles.py`, `ops_access.py`)을 그대로 적는다. id는 서버의 계정 권한과 같아야 한다.
const ACCOUNT_ROLES: readonly AdminRoleOption[] = [
  { id: "admin", label: "관리자", description: "모든 화면. 계정, 설정, 키, 수집 간격 변경과 실행 강제 종료" },
  { id: "operator", label: "운영자", description: "조회, 위치 추가와 수정, 수집과 작업 실행" },
];

type SettingsView = "audit" | "credentials";

function settingsSections(view: SettingsView | undefined, isAdmin: boolean) {
  return {
    accounts: view === "credentials",
    providers: view !== "audit",
    // 비밀번호·키 화면의 관리자는 계정 구역에서 자기 비밀번호를 바꾼다.
    password: view === undefined || (view === "credentials" && !isAdmin),
    records: view !== "credentials" && isAdmin,
    denied: view === "audit" && !isAdmin,
    externalKeys: view === "credentials" && isAdmin,
  };
}

/** 관리자 "설정": 계정, provider 키 상태·쓰기와 로그인·작업 기록. 공용 설정 구역(`@kor-travel/ui/settings`)을 쓴다. */
export function AdminSettingsView({ view }: { view?: SettingsView } = {}) {
  const client = useQueryClient();
  const access = useSettingsSession();
  const { sessionKey, isAdmin } = access;
  const show = settingsSections(view, isAdmin);
  const pageKey = ["weather-admin", "settings", sessionKey] as const;
  const settingsKey = [...pageKey, "provider-keys"] as const;
  const fetching = useIsFetching({ queryKey: pageKey }) > 0;
  const settings = useQuery({
    queryKey: settingsKey,
    enabled: sessionKey !== null && show.providers,
    queryFn: async () => (await getAdminSettings()).data,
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
      description={view === "audit" ? "관리 화면 로그인과 관리자가 바꾼 기록" : "제공기관 API 키와 관리자 계정 설정"}
      actions={
        <Button
          type="button"
          variant="outline"
          disabled={!sessionKey}
          loading={fetching}
          onClick={() => {
            if (access.isCurrent()) void client.refetchQueries({ queryKey: pageKey, type: "active" });
          }}
        >
          <RotateCcwIcon data-icon="inline-start" />
          <span className="max-sm:sr-only">새로고침</span>
        </Button>
      }
    >
      <div className="grid min-w-0 gap-4">
        {/* 창에 돌아와도 열린 임시 비밀번호 창이 남도록 세션 경계 밖에 둔다. */}
        {show.accounts ? <AdminAccountsSection session={access} roles={ACCOUNT_ROLES} /> : null}
        <SettingsBoundary sessionKey={sessionKey} state={access.state}
          errorFallback={<Button variant="outline" onClick={() => void access.retry()}>권한 확인 다시 시도</Button>}>
          <SettingsWorkspace sections={{
            providers: show.providers && (
              <ProviderFields access={access} settings={settings} save={save} />
            ),
            credentials: show.password && (
              <div onSubmitCapture={access.guardPasswordSubmit}>
                <AdminPasswordSection sessionKey={sessionKey} title="내 비밀번호" />
              </div>
            ),
            audit: show.records
              ? <AdminRecords sessionKey={sessionKey} pageKey={pageKey} />
              : show.denied && <p role="status">로그인과 작업 기록은 관리자만 볼 수 있습니다.</p>,
          }}>
            {show.externalKeys && sessionKey && (
              <ExternalReadKeys key={sessionKey} access={access} />
            )}
          </SettingsWorkspace>
        </SettingsBoundary>
      </div>
    </AdminShell>
  );
}

/** 관리자만 보는 로그인 기록과 작업 기록. */
function AdminRecords({ sessionKey, pageKey }: { sessionKey: string | null; pageKey: readonly (string | null)[] }) {
  const authEvents = useQuery({
    queryKey: [...pageKey, "auth-events"],
    queryFn: async () => ({ sessionKey, rows: (await getAuthEvents(50)).data }),
    enabled: sessionKey !== null,
    retry: false,
    gcTime: 0,
  });
  const auditEvents = useQuery({
    queryKey: [...pageKey, "audit-events"],
    queryFn: async () => (await getAuditEvents(50)).data,
    enabled: sessionKey !== null,
    retry: false,
    gcTime: 0,
  });
  return (
    <>
      <LoginHistory sessionKey={sessionKey} query={authEvents} />
      <ActionHistory sessionKey={sessionKey} query={auditEvents} />
    </>
  );
}

function LoginHistory({ sessionKey, query }: {
  sessionKey: string | null;
  query: UseQueryResult<{ sessionKey: string | null; rows: AuthEventRecord[] }>;
}) {
  const retry = () => void query.refetch();
  const failure = failureText("로그인 기록을 불러오지 못했습니다.", query.error);
  return (
    <SettingsBoundary sessionKey={sessionKey} state={query.isError && !query.data ? "error" : "ready"}
      errorMessage={failure} onRetry={retry}>
      <AuthEventSection sessionKey={sessionKey} rowsSessionKey={query.data?.sessionKey ?? null}
        title="로그인 기록" description="관리 화면 로그인·로그아웃 최근 50건(최신순, KST)"
        rows={toAuthEventRows(query.data?.rows)}
        loading={query.isFetching} error={query.isError ? <ErrorText>{failure}</ErrorText> : undefined} onRetry={retry} />
    </SettingsBoundary>
  );
}

function ActionHistory({ sessionKey, query }: { sessionKey: string | null; query: UseQueryResult<AuditEventRecord[]> }) {
  const rows = query.data;
  return (
    <SettingsBoundary sessionKey={sessionKey} state={rows ? "ready" : query.isError ? "error" : "loading"}
      errorMessage={failureText("작업 기록을 불러오지 못했습니다.", query.error)} onRetry={() => void query.refetch()}>
      <SettingsSection title="작업 기록" description="위치와 제공기관 키를 바꾼 최근 50건(최신순, KST)">
        {rows?.length ? (
          <ul aria-label="작업 기록" className="grid gap-3 text-sm sm:gap-2">
            {rows.map((row) => (
              <li key={row.id} className="flex flex-wrap gap-x-3 sm:grid sm:grid-cols-[12rem_10rem_9rem_1fr]">
                <span className="w-full text-kt-text-secondary tabular-nums sm:w-auto">{formatDateTime(row.at)}</span>
                <span className="font-medium wrap-anywhere">{row.actor}</span>
                <span>{auditActionLabel(row.action)}</span>
                <span className="wrap-anywhere">{row.target}</span>
              </li>
            ))}
          </ul>
        ) : <p className="text-sm text-kt-text-secondary">남은 기록이 없습니다.</p>}
      </SettingsSection>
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
      errorMessage={failureText("설정을 불러오지 못했습니다.", settings.error)} onRetry={() => void settings.refetch()}>
      {settings.isError && settings.data ? (
        <Alert variant="destructive">
          <AlertDescription><ErrorText>{failureText("설정을 새로 불러오지 못했습니다. 이전 정보를 표시합니다.", settings.error)}</ErrorText></AlertDescription>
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

function ExternalReadKeys({ access }: { access: ReturnType<typeof useSettingsSession> }) {
  const keys = useQuery({
    queryKey: ["weather-admin", "settings", access.sessionKey, "public-api-keys"],
    queryFn: async ({ signal }) => (await externalKeyApi.list(signal)).data,
    retry: false,
    gcTime: 0,
  });
  // 발급 원문은 쿼리·변경 캐시에 넣지 않는다. 늦은 응답도 새 계정에 넘기지 않는다.
  async function guarded<T>(send: () => Promise<{ data: T }>) {
    if (!access.isAdmin || !access.isCurrent()) throw new Error("세션이 만료되었습니다.");
    const { data } = await send();
    if (!access.isCurrent()) throw new Error("세션이 만료되었습니다.");
    return data;
  }
  const refresh = () => access.isCurrent() && keys.refetch();
  return (
    <ExternalKeysScreen
      dialogClassName="weather-external-key-dialog"
      keys={keys.data}
      loading={keys.isFetching}
      error={keys.isError ? "외부 API 키를 읽지 못했습니다." : null}
      onRetry={refresh}
      canEdit={access.isAdmin}
      onRefresh={refresh}
      onIssue={(body) => guarded(() => externalKeyApi.issue(body))}
      onChange={(id, changes) => guarded(() => externalKeyApi.change(id, changes))}
      onRevoke={(id) => guarded(() => externalKeyApi.revoke(id))}
      loadUsage={(id, signal) => guarded(() => externalKeyApi.usage(id, signal))}
    />
  );
}
