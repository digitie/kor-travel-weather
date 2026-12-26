import { Clock3, CircleHelp, MapPin, TriangleAlert, Waves } from "lucide-react";
import type { WeatherNotice } from "@/lib/weather-alerts";

const icons = { active: TriangleAlert, partial: MapPin, late: Clock3, uncertain: CircleHelp, marine: Waves };

export function WeatherAlertChip({ notice }: { notice: WeatherNotice }) {
  const Icon = icons[notice.tone];
  return <span className="weather-alert-chip" data-tone={notice.tone}>
    <Icon size={13} aria-hidden="true" />
    <span>{notice.status || notice.title}
      {notice.issued && <span className="weather-issued">{notice.issued}</span>}
    </span>
  </span>;
}

export function WeatherNotices({ notices, full = true, omitted = 0 }: {
  notices: WeatherNotice[]; full?: boolean; omitted?: number;
}) {
  // 선택한 상세에만 빈 영역부터 두어 비동기로 도착한 특보도 읽는다.
  return <div aria-live="polite" aria-atomic="true" className={notices.length ? undefined : "sr-only"}>
    {notices.length > 0 && <section className="weather-notices" aria-label="기상특보">
      {full && notices[0].legacySeverity && <strong>기상특보</strong>}
      {(full ? notices : notices.slice(0, 1)).map(notice => {
        const Icon = icons[notice.tone];
        return <div key={notice.id} data-tone={notice.tone} className="weather-alert-panel">
          <div className="weather-alert-panel-heading">
            <Icon aria-hidden="true" size={17} />
            <strong><span>{notice.title}</span>{full && notice.legacySeverity && ` · ${notice.legacySeverity}`}</strong>
            {notice.status && <b>{notice.status}</b>}
          </div>
          {full && <p>{notice.description}</p>}
          {notice.issued && <small>{notice.issued}</small>}
        </div>;
      })}
      {!full && notices.length > 1 && <small>안내 {notices.length - 1}건 더 보기 · 상세를 펼쳐 주세요</small>}
      {omitted > 0 && <small>특보 {omitted}건은 이 화면에 표시되지 않습니다.</small>}
    </section>}
  </div>;
}
