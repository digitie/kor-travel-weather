# PR별 작업 기록

조각 도구는 형제 checkout의 common `tools/fragments.py`이고 규칙은 [docs/fragments.toml](../fragments.toml)에 있다.
`../kor-travel-common`은 CI가 쓰는 `ci.yml` `policy` job의 고정 커밋으로 맞춘다. 최신 인계 내용은 아래 명령으로 읽은 다음 [기존 기록](../journal.md)과 [최근 우선순위](../resume.md)를 확인한다.

```sh
python3 ../kor-travel-common/tools/fragments.py --root . print journal
```

## PR을 작성할 때

1. `docs/journal.d/<브랜치>.md`에 자기 PR의 기록을 남긴다. 브랜치의 `/`를 `-`로 바꾼다.
   예를 들어 `codex/fix-grid`는 `codex-fix-grid.md`가 된다. 작업 ID도 가능하다.
   영문·숫자로 시작하고 나머지는 영문·숫자·점·밑줄·붙임표만 쓴다.
   이미 main에 같은 파일이 있으면 PR 번호를 붙여 새로 만든다.
2. 첫 줄에 날짜와 제목을 쓰고 변경 사항, 검증 결과, 미확인 사항을 기록한다.
   후속 작업은 `- 다음:` 줄에 쓰고 백로그는 [tasks.md](../tasks.md)에서 관리한다.
   상대 경로는 합친 뒤의 `docs/journal.md`를 기준으로 작성한다.
3. UTF-8과 LF를 사용한다. BOM, 충돌 마커, 최상위 제목은 허용하지 않는다.
   `python3 ../kor-travel-common/tools/fragments.py --root . check`로 형식을, 커밋 후
   `python3 ../kor-travel-common/tools/fragments.py --root . policy --base origin/main`으로 변경 범위를 검사한다.

```md
## 2026-12-13 — 격자별 집계 보완

- 검증한 내용과 남아 있는 제약을 기록한다.
- 다음: 첫 정기 수집 결과를 확인한다.
```

일반 PR에서는 새 조각이 필수다. `journal.md`를 직접 수정하거나 `resume.md`를 함께 수정하지 않는다.
이미 열려 있는 PR도 동기화할 때 새 항목과 다음 작업을 자기 파일로 옮기고 두 문서는 기준 브랜치 상태로 복원한다.
우선순위만 바뀌면 `docs/resume.md` 단독 PR을 사용한다.

## 기록을 합칠 때

다른 접기 PR이 없는지 확인하고 전체 Git 이력이 있는 새 브랜치에서 실행한다.
접기는 주 1회 또는 조각이 10개 이상일 때 권장한다. 자동으로 main에 쓰지 않는다.

```sh
git fetch origin main
git switch -c docs/fold-journal-YYYYMMDD origin/main
python3 ../kor-travel-common/tools/fragments.py --root . apply
git diff --stat
```

main의 첫 부모 이력에서 나중에 들어온 기록을 먼저 둔다. 같은 커밋에 들어온 기록은 파일 이름순이다.
읽기 모드에서는 미커밋 기록이 가장 먼저 나온다. 합치기는 아직 커밋하지 않은 기록이 있으면 중단한다.
열린 후속 작업을 검토해 필요할 때만 `docs/resume.md`의 현재 상태를 정리한다.
이 PR에는 `docs/journal.md`, 합친 조각의 삭제, 선택적으로 `docs/resume.md`만 포함한다.
CI가 삭제한 원본과 합친 결과를 비교한다. 그 사이에 들어온 다른 조각은 다음에 합친다.
