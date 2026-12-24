// SPDX-License-Identifier: GPL-3.0-or-later
/** 메뉴, 로그인, 첫 비밀번호 화면의 같은 자리에 보이는 이름. 상단 바 제목("날씨 - <페이지>")에도 쓴다. */
export const ADMIN_AREA = "날씨";
/** 세 화면이 함께 쓰는 색. */
export const RAIL_SERVICE = "weather";

/** 로그인과 첫 비밀번호 화면에 넘기는 값. */
export const LOGIN_BRAND = { brand: ADMIN_AREA, railService: RAIL_SERVICE } as const;
