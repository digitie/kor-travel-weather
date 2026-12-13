"""일반 PR과 작업 기록을 합치는 문서 PR을 구분한다."""

import sys

from assemble_fragments import DIRECTORY, JOURNAL, RESUME, assemble, block, fragments, git, ordered


def check(base: str) -> None:
    fragments()
    start = git("merge-base", base, "HEAD").strip()
    span = f"{start}..HEAD"
    fields = git("diff", "--no-renames", "--name-status", "-z", span).split("\0")[:-1]
    changes = dict(zip(fields[1::2], fields[::2], strict=True))
    if RESUME in changes and (changes[RESUME] != "M" or not git("show", f"HEAD:{RESUME}").strip()):
        raise ValueError("인계 문서를 삭제하거나 비울 수 없습니다.")
    deleted = {}
    added = set()
    for path, status in changes.items():
        if not path.startswith(DIRECTORY + "/") or path == DIRECTORY + "/README.md":
            continue
        if status == "D":
            deleted[path] = git("show", f"{start}:{path}")
        elif status == "A":
            added.add(path)
        else:
            raise ValueError(f"{path}: 기존 조각을 고치지 말고 새 조각을 추가하세요.")
    if deleted:
        if set(changes) - deleted.keys() - {JOURNAL, RESUME}:
            raise ValueError("기록을 합치는 PR에는 다른 변경을 섞지 마세요.")
        # 접기 브랜치를 만든 뒤 main에 들어온 더 최신 조각은 다음 PR로 남긴다.
        original = {
            name: ""
            for name in git("ls-tree", "-r", "--name-only", start, "--", DIRECTORY).splitlines()
            if name != DIRECTORY + "/README.md"
        }
        if set(ordered(original, start)[-len(deleted) :]) != set(deleted):
            raise ValueError("이전 조각을 남기고 새 조각부터 합칠 수 없습니다.")
        previous = git("show", f"{start}:{JOURNAL}")
        if git("show", f"HEAD:{JOURNAL}") != assemble(previous, block(deleted, start)):
            raise ValueError("삭제한 조각과 합친 내용 또는 순서가 다릅니다.")
        return
    if set(changes) == {RESUME}:
        return
    if RESUME in changes or JOURNAL in changes:
        raise ValueError("기록은 새 조각에 쓰고 우선순위는 resume.md 단독 PR로 작성하세요.")
    if not added:
        raise ValueError("docs/journal.d/에 이번 PR의 작업 기록을 추가하세요.")


if __name__ == "__main__":
    try:
        check(sys.argv[1] if len(sys.argv) > 1 else "origin/main")
    except ValueError as error:
        sys.exit(str(error))
