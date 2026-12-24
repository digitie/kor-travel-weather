// SPDX-License-Identifier: GPL-3.0-or-later
/** 메뉴, 로그인, 첫 비밀번호 화면이 함께 쓰는 색. */
export const RAIL_SERVICE = "weather";

/** 로그인과 첫 비밀번호 화면의 이름과 색. 두 화면이 이어지므로 같은 값을 쓴다. */
export const LOGIN_BRAND = {
  brand: "Weather Scraper Admin UI",
  railService: RAIL_SERVICE,
  surfaceClassName: "map-common-surface",
} as const;
