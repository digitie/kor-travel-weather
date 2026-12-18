import { redirect } from "next/navigation";

/**
 * 날씨 관리 UI의 홈은 `/`다. `/admin`은 `/admin/ops`·`/admin/dagster`의 부모 경로일 뿐 화면이 없어,
 * 관리 화면이 `/admin`에 있는 kor-travel-geo처럼 `/admin`으로 들어오면(북마크·직접 입력) 로그인 뒤
 * `next=/admin`으로 돌아와 404가 났다. 부모 경로는 홈으로 보낸다.
 */
export default function Page() {
  redirect("/");
}
