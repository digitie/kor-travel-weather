import { createAdminLogoutController, createOpsSessionEvents } from "@kor-travel/ui/ops";

const adminLogout = createOpsSessionEvents("ktm:admin-logout");

export const {
  begin: beginAdminLogout,
  cancel: cancelPendingAdminLogout,
  isPending: isAdminLogoutPending,
} = createAdminLogoutController();

export function publishAdminLogout(): void {
  try {
    adminLogout.logout();
  } catch {
    // 알림 실패로 로그인 화면 이동이 중단되지 않게 한다.
  }
}

export function subscribeAdminLogout(listener: () => void): () => void {
  const unsubscribe = adminLogout.subscribe(listener);
  return () => {
    try {
      unsubscribe();
    } catch {
      // 채널을 닫지 못해도 나머지 세션 구독은 정리한다.
    }
  };
}
