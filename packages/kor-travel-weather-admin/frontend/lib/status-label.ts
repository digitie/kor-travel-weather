// 공통 관리자 어휘를 기존 이름으로 제공한다. 화면별 문구와 색상은 각 배지에서 선택한다.
export {
  ADMIN_STATUS_LABELS as STATUS_LABELS,
  ADMIN_STATUS_TONES as STATUS_TONE,
  adminHttpStatusTone as httpStatusTone,
  adminStatusLabel as statusLabel,
  adminStatusTone as toneFor,
  normalizeAdminStatusKey as normalizeStatusKey,
  type OpsTone as StatusTone,
} from "@kor-travel/ui/ops";
