/**
 * Weather API가 관리 화면의 서버를 알아보는 token header. 새 이름과 옛 이름에 같은 값을 보낸다. API만 옛 버전으로
 * 되돌려도 화면이 움직이게 하려는 것이다. 옛 이름은 API가 받지 않게 된 뒤에 뺀다.
 */
export function adminTokenHeaders(token: string): Record<string, string> {
  return { "x-kor-travel-weather-admin-proxy-secret": token, "x-admin-token": token };
}
