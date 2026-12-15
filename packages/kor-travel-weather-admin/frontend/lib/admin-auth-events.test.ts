import { afterEach, expect, it, vi } from "vitest";

import {
  beginAdminLogout,
  cancelPendingAdminLogout,
  isAdminLogoutPending,
  publishAdminLogout,
  subscribeAdminLogout,
} from "./admin-auth-events";
import { invalidateOpsSession, subscribeOpsSession } from "./ops-client";

afterEach(() => {
  cancelPendingAdminLogout();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const logoutKey = "ktm:admin-logout";

it("중복 로그아웃을 막고 실패 후에는 즉시 재시도할 수 있다", () => {
  vi.stubGlobal("window", new EventTarget());
  vi.stubGlobal("BroadcastChannel", undefined);
  expect(beginAdminLogout()).toBe(true);
  expect(beginAdminLogout()).toBe(false);
  publishAdminLogout();
  expect(isAdminLogoutPending()).toBe(true);
  cancelPendingAdminLogout();
  expect(isAdminLogoutPending()).toBe(false);
  expect(beginAdminLogout()).toBe(true);
});

it("단조 시각이 역행하거나 15초가 지나면 이동 대기를 해제한다", () => {
  vi.stubGlobal("window", new EventTarget());
  const now = vi.spyOn(performance, "now").mockReturnValue(100);
  expect(beginAdminLogout()).toBe(true);
  now.mockReturnValue(90);
  expect(isAdminLogoutPending()).toBe(false);
  expect(beginAdminLogout()).toBe(true);
  now.mockReturnValue(15_089);
  expect(beginAdminLogout()).toBe(false);
  now.mockReturnValue(15_090);
  expect(beginAdminLogout()).toBe(true);
});

it("BroadcastChannel이 없어도 로그아웃은 저장소로 다른 탭의 운영 화면을 잠근다", () => {
  vi.stubGlobal("BroadcastChannel", undefined);
  const tab = new EventTarget();
  const setItem = vi.fn();
  vi.stubGlobal("window", Object.assign(tab, { localStorage: { getItem: () => null, setItem } }));
  const invalidate = vi.fn();
  const unsubscribe = subscribeOpsSession(invalidate);
  try {
    invalidateOpsSession();
    expect(invalidate).toHaveBeenCalledOnce();
    expect(setItem).not.toHaveBeenCalled();

    publishAdminLogout();
    expect(invalidate).toHaveBeenCalledTimes(2);
    expect(setItem).toHaveBeenCalledWith(logoutKey, expect.stringMatching(/^\d+$/));

    tab.dispatchEvent(Object.assign(new Event("storage"), { key: "other" }));
    expect(invalidate).toHaveBeenCalledTimes(2);
    tab.dispatchEvent(Object.assign(new Event("storage"), { key: logoutKey }));
    expect(invalidate).toHaveBeenCalledTimes(3);
    expect(isAdminLogoutPending()).toBe(false);
  } finally {
    unsubscribe();
  }
  tab.dispatchEvent(Object.assign(new Event("storage"), { key: logoutKey }));
  publishAdminLogout();
  expect(invalidate).toHaveBeenCalledTimes(3);
});

it("저장소가 차단되면 채널에 빈 알림만 보내고 양쪽 채널을 닫는다", () => {
  vi.stubGlobal("window", new EventTarget());
  const post = vi.fn();
  const close = vi.fn();
  let receive!: () => void;
  vi.stubGlobal("BroadcastChannel", class {
    set onmessage(listener: () => void) { receive = listener; }
    postMessage = post;
    close = close;
  });
  const listener = vi.fn();
  const unsubscribe = subscribeAdminLogout(listener);
  try {
    publishAdminLogout();
    expect(post).toHaveBeenCalledWith(null);
    expect(listener).toHaveBeenCalledOnce();
    receive();
    expect(listener).toHaveBeenCalledTimes(2);
  } finally {
    unsubscribe();
  }
  expect(close).toHaveBeenCalledTimes(2);
});

it("저장소와 채널을 모두 사용할 수 없어도 현재 탭 로그아웃은 동작한다", () => {
  vi.stubGlobal("window", new EventTarget());
  vi.stubGlobal("BroadcastChannel", undefined);
  const listener = vi.fn();
  const unsubscribe = subscribeAdminLogout(listener);
  try {
    publishAdminLogout();
    expect(listener).toHaveBeenCalledOnce();
  } finally {
    unsubscribe();
  }
});
