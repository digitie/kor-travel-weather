"""공개 API 문맥에서만 pool 대기를 남은 요청 시간으로 줄인다.

마감 문맥(:data:`READ_DEADLINE`)과 pool 대기 축소는 common ``kortravelcommon.web.read_budget``이
소유한다. 이 모듈은 pool 입장 대기를 ``read_stage("pool_admission")``으로 관측하는 층만 더한다.
"""

from kortravelcommon.web.read_budget import READ_DEADLINE, DeadlineQueuePool
from sqlalchemy.pool import PoolProxiedConnection

from .read_performance import read_stage

__all__ = ["READ_DEADLINE", "ReadDeadlineQueuePool"]


class ReadDeadlineQueuePool(DeadlineQueuePool):
    # 공유 pool의 기준 대기값은 바꾸지 않고 요청 문맥의 마감까지만 줄인다(common 구현).
    # collector/admin처럼 마감이 없는 문맥은 기준값을 그대로 쓴다.
    def connect(self) -> PoolProxiedConnection:
        with read_stage("pool_admission"):
            return super().connect()
