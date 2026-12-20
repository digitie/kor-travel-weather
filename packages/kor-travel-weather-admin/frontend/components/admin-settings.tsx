// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { AdminPasswordSection, SettingsWorkspace, AuthEventSection, SettingsBoundary, SecretSettingsForm, SecretStatusBadge, SettingsSection } from "@kor-travel/ui/settings";
import type { ColumnDef } from "@kor-travel/ui/virtual-table";
import { useQuery, useQueryClient, type UseQueryResult } from "@tanstack/react-query";
import { RotateCcwIcon, Trash2Icon } from "lucide-react";
import { useState } from "react";

import { AdminShell } from "@/components/admin-shell";
import { useConfirm } from "@/components/confirm-dialog";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { DataTable } from "@/components/ui/data-table";
import { useSettingsSession } from "@/components/settings-session";
import {
  providerKeyAnchor,
  providerKeyEntries,
  providerKeyReadOnlyReason,
  secretFieldSpecs,
  SOURCE_LABELS,
  toAuthEventRows,
  toSecretStatus,
  type ProviderKeyEntry,
} from "@/lib/admin-settings";
import { getAdminSettings, getAuthEvents, updateAdminSettings, type AdminSettings, type AuthEventRecord } from "@/lib/api";
import { formatDateTime } from "@kor-travel/ui/admin-format";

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
      description={view === "audit" ? "관리 화면 로그인·로그아웃 기록" : "제공처 API 키와 관리자 계정 설정"}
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
          credentials: view !== "audit" && (
            <CredentialFields access={access} settings={settings} save={save} />
          ),
          audit: view !== "credentials" && (isAdmin
            ? <LoginHistory sessionKey={sessionKey} query={authEvents} />
            : view === "audit" ? <p>로그인 기록은 관리자만 볼 수 있습니다.</p> : null),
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

function CredentialFields({ access, settings, save }: {
  access: ReturnType<typeof useSettingsSession>;
  settings: UseQueryResult<AdminSettings>;
  save: (changes: Record<string, string | null>) => Promise<void>;
}) {
  const { sessionKey, isAdmin } = access;
  const entries = providerKeyEntries(settings.data);
  const readOnlyReason = providerKeyReadOnlyReason(settings.data, isAdmin);

  return (
    <div className="grid min-w-0 gap-5">
      {isAdmin ? (
        <div onSubmitCapture={access.guardPasswordSubmit}>
          <AdminPasswordSection sessionKey={sessionKey} />
        </div>
      ) : null}
      {settings.isError ? (
        <Alert variant="destructive">
          <AlertDescription>
            설정을 불러오지 못했습니다.
          </AlertDescription>
        </Alert>
      ) : null}
      {settings.isPending ? (
        <p role="status" className="text-sm text-text-secondary">설정을 불러오는 중입니다.</p>
      ) : null}
      {settings.data ? (
        <>
          <SecretSettingsForm
            title="제공처 API 키"
            description="입력한 키는 암호화해 저장하고 다시 보여 주지 않습니다. 비워 둔 항목은 현재 값을 유지하며 다음 수집 실행부터 반영됩니다."
            fields={secretFieldSpecs(entries)}
            canEdit={readOnlyReason === null}
            readOnlyNotice={readOnlyReason ?? undefined}
            onSave={save}
          />
          <ProviderKeySources
            entries={entries}
            canEdit={readOnlyReason === null}
            onClear={(key) => save({ [key]: null })}
          />
        </>
      ) : null}
    </div>
  );
}

function ProviderKeySources({
  entries,
  canEdit,
  onClear,
}: {
  entries: readonly ProviderKeyEntry[];
  canEdit: boolean;
  onClear: (key: string) => Promise<void>;
}) {
  const confirm = useConfirm();
  const [notice, setNotice] = useState<{ tone: "success" | "error"; message: string } | null>(null);
  const [clearing, setClearing] = useState<string | null>(null);

  async function remove(entry: ProviderKeyEntry) {
    const ok = await confirm({
      title: `${entry.label}에 저장한 키를 삭제할까요?`,
      description: `환경 변수 ${entry.env_var}가 있으면 그 값으로 돌아갑니다.`,
      confirmLabel: "삭제",
      destructive: true,
    });
    if (!ok || clearing !== null) return;
    setNotice(null);
    setClearing(entry.key);
    try {
      await onClear(entry.key);
      setNotice({ tone: "success", message: `${entry.label}에 저장했던 키를 삭제했습니다.` });
    } catch {
      setNotice({ tone: "error", message: "키를 삭제하지 못했습니다. 다시 시도해 주세요." });
    } finally {
      setClearing(null);
    }
  }

  return (
    <SettingsSection
      title="키 출처"
      description="실효값은 관리 화면에서 저장한 키가 환경 변수보다 우선합니다. 환경 변수로 설정한 키는 이 화면에서 지울 수 없습니다."
    >
      {notice ? (
        <p role={notice.tone === "error" ? "alert" : "status"}
          className={notice.tone === "error" ? "text-xs text-destructive" : "text-xs text-text-secondary"}>
          {notice.message}
        </p>
      ) : null}
      <DataTable
        ariaLabel="제공처 API 키 출처"
        data={[...entries]}
        getRowId={(entry) => entry.key}
        emptyMessage="설정할 수 있는 키가 없습니다."
        columns={[
          {
            id: "label",
            header: "이름",
            enableSorting: false,
            cell: ({ row }) => (
              <span id={providerKeyAnchor(row.original.key)} className="font-medium whitespace-normal break-keep">
                {row.original.label}
              </span>
            ),
          },
          {
            id: "status",
            header: "상태",
            enableSorting: false,
            cell: ({ row }) => <SecretStatusBadge status={toSecretStatus(row.original)} />,
          },
          {
            id: "source",
            header: "출처",
            enableSorting: false,
            cell: ({ row }) => <span data-source={row.original.source}>{SOURCE_LABELS[row.original.source]}</span>,
          },
          {
            id: "env",
            header: "환경 변수",
            enableSorting: false,
            cell: ({ row }) => <code className="font-mono text-xs">{row.original.env_var}</code>,
          },
          {
            id: "updated",
            header: "저장 시각",
            enableSorting: false,
            cell: ({ row }) => {
              const entry = row.original;
              if (!entry.updated_at) return "—";
              return (
                <span className="whitespace-normal">
                  <time dateTime={entry.updated_at}>{formatDateTime(entry.updated_at)}</time>
                  {entry.updated_by ? <span className="block text-xs text-text-secondary">{entry.updated_by}</span> : null}
                </span>
              );
            },
          },
          {
            id: "actions",
            header: "",
            enableSorting: false,
            cell: ({ row }) => {
              const entry = row.original;
              if (entry.source !== "db" || !canEdit) return null;
              return (
                <Button
                  type="button"
                  size="sm"
                  variant="destructive"
                  loading={clearing === entry.key}
                  disabled={clearing !== null}
                  aria-label={`${entry.label} 저장한 키 삭제`}
                  onClick={() => void remove(entry)}
                >
                  <Trash2Icon data-icon="inline-start" />
                  저장한 키 삭제
                </Button>
              );
            },
          },
        ] satisfies ColumnDef<ProviderKeyEntry, unknown>[]}
      />
    </SettingsSection>
  );
}
