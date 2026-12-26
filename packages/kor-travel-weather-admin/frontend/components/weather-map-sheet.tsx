"use client";

import { useLayoutEffect, type ReactNode, type RefObject } from "react";
import { Crosshair, RotateCw } from "lucide-react";
import { useMediaQuery } from "@kor-travel/ui/use-media-query";
import {
  DetailSheet,
  DetailSheetBody,
  DetailSheetClose,
  DetailSheetHandle,
  DetailSheetHeader,
  DetailSheetTitle,
} from "@kor-travel/ui/detail-sheet";

import { WeatherNotices } from "./weather-notices";
import type { WeatherNotice } from "@/lib/weather-alerts";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import type { WeatherValue } from "@/lib/api";
import { dateLabel, DETAIL_METRICS, hourLabel, hourlyWeather, kst, weatherDetailText, weatherMetric } from "@/lib/weather-detail-model";
import { WEATHER_SHEET_COVERED, WEATHER_SHEET_COVERED_LEFT } from "@/lib/weather-viewport";

type Condition = { icon: string; label: string };

export type WeatherSheetProps = {
  id: string;
  name: string;
  region: string | null;
  values: WeatherValue[];
  forecast: WeatherValue[];
  loading: boolean;
  forecastLoading: boolean;
  /** 현재 날씨·예보를 받지 못한 까닭. 있으면 그 자리에 보인다. */
  failure: ReactNode;
  forecastFailure: ReactNode;
  notices: WeatherNotice[];
  omittedAlerts: number;
  collectedAt: Date | null;
  fresh: boolean;
  condition: (rows: WeatherValue[]) => Condition;
  expanded: boolean;
  onExpandedChange: (expanded: boolean) => void;
  onClose: () => void;
  onRefresh: () => void;
  onLocate: () => void;
  sheetRef: RefObject<HTMLElement | null>;
  finalFocus: RefObject<HTMLElement | null>;
  info: ReactNode;
  children: ReactNode;
};

/** 휴대폰 가로처럼 낮은 화면. 아래 시트는 지도를 다 가려 왼쪽에 세로로 붙인다. */
const SIDE_QUERY = "(min-width: 40rem) and (max-height: 30rem)";

const has = (rows: WeatherValue[], keys: readonly string[]) => Boolean(weatherMetric(rows, keys));

function Now({ model, className }: { model: WeatherSheetProps; className: string }) {
  if (model.loading) return <Skeleton className={`weather-sheet-now h-7 w-20 ${className}`} />;
  if (!has(model.values, DETAIL_METRICS.temperature)) return null;
  const { icon, label } = model.condition(model.values);
  return (
    <p className={`weather-sheet-now ${className}`}>
      {icon ? <span aria-hidden="true">{icon}</span> : null}
      <strong>{weatherDetailText(model.values, DETAIL_METRICS.temperature, "°")}</strong>
      {label ? <span>{label}</span> : null}
    </p>
  );
}

/** 체감·강수·바람을 한 줄로 보인다. 제공되지 않은 값의 자리는 습도가 채운다. */
function Facts({ values, forecast }: Pick<WeatherSheetProps, "values" | "forecast">) {
  // 강수확률은 예보에만 있다. 현재값이 없거나 첫 예보가 한 시간보다 뒤면 지금 날씨 줄에 섞지 않는다.
  const first = values.length ? hourlyWeather(forecast)[0] : undefined;
  const next = first && Date.parse(first.time) - Date.now() <= 3_600_000 ? first.values : [];
  const wind = [
    has(values, DETAIL_METRICS.direction) ? weatherDetailText(values, DETAIL_METRICS.direction, "°").split(" ")[0] : "",
    has(values, DETAIL_METRICS.wind) ? weatherDetailText(values, DETAIL_METRICS.wind, "m/s") : "",
  ].filter(Boolean).join(" ");
  const facts = [
    ["체감", has(values, DETAIL_METRICS.feels) ? weatherDetailText(values, DETAIL_METRICS.feels, "°") : ""],
    ["강수", has(next, DETAIL_METRICS.probability) ? weatherDetailText(next, DETAIL_METRICS.probability, "%") : ""],
    ["바람", wind],
    ["습도", has(values, DETAIL_METRICS.humidity) ? weatherDetailText(values, DETAIL_METRICS.humidity, "%") : ""],
  ].filter(([, value]) => value).slice(0, 3);
  if (!facts.length) return null;
  return (
    <dl className="weather-sheet-facts">
      {facts.map(([label, value]) => (
        <div key={label}><dt>{label}</dt><dd>{value}</dd></div>
      ))}
    </dl>
  );
}

function Hours({ model }: { model: WeatherSheetProps }) {
  if (model.forecastLoading) return <Skeleton className="mt-2.5 h-16 w-full" />;
  if (model.forecastFailure) return model.forecastFailure;
  const slots = hourlyWeather(model.forecast).slice(0, 6);
  if (!slots.length) return <p className="weather-sheet-time">시간별 예보가 없습니다.</p>;
  return (
    <ol className="weather-sheet-hours" aria-label="다음 여섯 시간 예보">
      {slots.map((slot) => {
        const { icon, label } = model.condition(slot.values);
        return (
          <li key={slot.time}>
            <time dateTime={slot.time}>{hourLabel(slot.time)}</time>
            {icon ? <span role="img" aria-label={label}>{icon}</span> : <span aria-label="하늘 상태 없음" role="img">–</span>}
            <strong>{weatherDetailText(slot.values, DETAIL_METRICS.temperature, "°")}</strong>
          </li>
        );
      })}
    </ol>
  );
}

function CollectedAt({ at, fresh }: { at: Date | null; fresh: boolean }) {
  if (!at) return null;
  const today = dateLabel(at.getTime()) === dateLabel(Date.now());
  return (
    <p className="weather-sheet-time">
      {fresh ? null : <strong>오래된 자료 · </strong>}
      {today ? "" : `${dateLabel(at.getTime())} `}{kst(at.getTime()).slice(11, 16)} 수집
    </p>
  );
}

/** 시트가 덮는 크기를 지도에 알린다. 출처 단추를 올리고 고른 곳을 보이는 자리에 맞추는 데 쓴다. */
function useCovered(sheet: RefObject<HTMLElement | null>, expanded: boolean, side: boolean) {
  useLayoutEffect(() => {
    const node = sheet.current;
    const stage = node?.closest<HTMLElement>(".weather-region-stage");
    if (!node || !stage || (expanded && !side)) return;
    const measure = () => {
      if (node.hasAttribute("data-dragging")) return;
      const area = stage.getBoundingClientRect();
      // 옆에 붙은 시트는 아래를 덮지 않지만, 낮은 화면이라 지도 아래쪽이 화면 밖에 있다.
      const bottom = area.bottom - window.innerHeight + (side ? 0 : node.offsetHeight);
      const left = side ? node.offsetWidth - area.left : 0;
      stage.style.setProperty(WEATHER_SHEET_COVERED, `${Math.max(0, Math.round(bottom))}px`);
      stage.style.setProperty(WEATHER_SHEET_COVERED_LEFT, `${Math.max(0, Math.round(left))}px`);
    };
    measure();
    const observer = new ResizeObserver(measure);
    // 펼쳤다 접으면 높이가 움직이는 동안 재므로 시트가 멈춘 뒤의 높이까지 따라간다.
    observer.observe(stage);
    observer.observe(node);
    window.addEventListener("resize", measure);
    window.addEventListener("scroll", measure, { passive: true });
    return () => {
      observer.disconnect();
      window.removeEventListener("resize", measure);
      window.removeEventListener("scroll", measure);
    };
  }, [sheet, expanded, side]);
  useLayoutEffect(() => {
    const stage = sheet.current?.closest<HTMLElement>(".weather-region-stage");
    return () => {
      stage?.style.removeProperty(WEATHER_SHEET_COVERED);
      stage?.style.removeProperty(WEATHER_SHEET_COVERED_LEFT);
    };
  }, [sheet]);
}

/** 좁은 화면의 날씨 상세. 접힌 높이에서 지금 날씨와 다음 여섯 시간을 모두 보인다. */
export function WeatherSheet(model: WeatherSheetProps) {
  const side = useMediaQuery(SIDE_QUERY);
  // 옆에 붙은 시트는 높이가 하나라 늘 전체를 보인다.
  const full = side || model.expanded;
  useCovered(model.sheetRef, model.expanded, side);
  return (
    <DetailSheet
      ref={model.sheetRef}
      open
      onClose={model.onClose}
      contentKey={model.id}
      expanded={model.expanded}
      onExpandedChange={model.onExpandedChange}
      finalFocus={model.finalFocus}
      dockedQuery={SIDE_QUERY}
      onKeyDown={(event) => {
        // 지도를 크게 보는 중에는 작업면도 Escape를 듣는다. 시트 안에서 누른 것은 시트의 한 단계만 닫는다.
        if (event.key !== "Escape" || event.defaultPrevented || event.nativeEvent.isComposing) return;
        event.preventDefault();
        if (model.expanded && !side) model.onExpandedChange(false);
        else model.onClose();
      }}
      className="weather-inspector weather-sheet"
    >
      <DetailSheetHandle />
      <DetailSheetHeader>
        <div className="weather-sheet-heading">
          <DetailSheetTitle>{model.name}</DetailSheetTitle>
          {model.region ? <p>{model.region}</p> : null}
        </div>
        <Now model={model} className="weather-sheet-now-wide" />
        <DetailSheetClose />
      </DetailSheetHeader>
      <DetailSheetBody>
        <Now model={model} className="weather-sheet-now-narrow" />
        <WeatherNotices notices={model.notices} full={full} omitted={model.omittedAlerts} />
        {model.failure}
        <Facts values={model.values} forecast={model.forecast} />
        {full ? null : <Hours model={model} />}
        <CollectedAt at={model.collectedAt} fresh={model.fresh} />
        {full ? (
          <>
            <div className="weather-sheet-actions">
              <Button type="button" variant="outline" size="sm" onClick={model.onRefresh}>
                <RotateCw aria-hidden="true" />새로고침
              </Button>
              <Button type="button" variant="outline" size="sm" onClick={model.onLocate}>
                <Crosshair aria-hidden="true" />지도에서 보기
              </Button>
              {model.info}
            </div>
            {model.children}
          </>
        ) : null}
      </DetailSheetBody>
    </DetailSheet>
  );
}
