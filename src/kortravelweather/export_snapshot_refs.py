"""snapshot 발급 TX 안의 참조를 순서 그대로 작은 문장으로 저장한다."""

from sqlalchemy import String, bindparam, func, literal, select, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Session

from .export_artifacts import ExportGuardTimeout

_CHUNK = 512


class ReferencedPlanMissing(ExportGuardTimeout):
    """참조 generation의 scope plan이 선택 RR 뒤에 지워졌다(끝난 attempt 보존 정리와의 경합).

    일시 경합이다. 발급 TX를 되돌리고 새 선택으로 다시 발급한다.
    """


#: ref INSERT(FK 검사가 generation 행을 KEY SHARE로 잠근다) 뒤에 보는 plan 존재. 보존 정리는
#: generation 행을 FOR UPDATE로 잠근 뒤 plan을 지우므로, 정리가 먼저 잠갔으면 이 TX의 FK 검사가
#: 정리 commit까지 기다리고 이 READ COMMITTED 문장이 지워진 plan을 본다.
_MISSING_PLANS = text(
    "SELECT count(*) FROM weather_export_generations AS g "
    "WHERE g.generation_id = ANY(:ids) AND NOT EXISTS ("
    "SELECT 1 FROM weather_export_scope_plans AS p WHERE p.attempt_id = g.attempt_id)"
)


def insert_snapshot_refs(connection, table, snapshot_id, generation_ids):
    generation_ids = tuple(generation_ids)
    bind = connection.get_bind(clause=table) if isinstance(connection, Session) else connection
    if generation_ids and bind.dialect.name == "postgresql":
        # 큰 FK 검사 한 문장이 5초 SQL 상한을 넘었다. TX/파일 guard는 나누지 않아
        # 뒤 묶음이 실패해도 snapshot과 앞 묶음의 참조가 함께 rollback된다.
        for start in range(0, len(generation_ids), _CHUNK):
            source = func.unnest(bindparam(
                None, list(generation_ids[start:start + _CHUNK]),
                type_=ARRAY(String()), unique=True,
            )).table_valued("generation_id", with_ordinality="ordinal").render_derived()
            connection.execute(table.insert().from_select(
                ["snapshot_id", "ordinal", "generation_id"],
                select(literal(snapshot_id), source.c.ordinal + start - 1, source.c.generation_id),
            ))
        for start in range(0, len(generation_ids), _CHUNK):
            params = {"ids": list(generation_ids[start:start + _CHUNK])}
            result = (
                connection.execute(_MISSING_PLANS, params, bind_arguments={"clause": table})
                if isinstance(connection, Session)
                else connection.execute(_MISSING_PLANS, params)
            )
            if result.scalar_one():
                raise ReferencedPlanMissing("참조 세대의 불변 plan이 발급 중에 지워졌습니다.")
    else:
        # 빈 집합의 기존 INSERT 오류·비 PG 동작도 바꾸지 않는다.
        connection.execute(table.insert(), [
            {"snapshot_id": snapshot_id, "ordinal": ordinal, "generation_id": generation}
            for ordinal, generation in enumerate(generation_ids)
        ])
