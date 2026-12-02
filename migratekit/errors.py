"""统一异常定义。

跨库/跨进程调用超时后，调用方必须用探测结果区分两种情况：
- ``RpcTimeoutKind.NOT_WRITTEN``   ：服务端在提交前中止，数据没落库；
- ``RpcTimeoutKind.WRITTEN_LOST_REPLY``：服务端已经提交，只是回包丢失。
"""

from __future__ import annotations


class MigrateError(Exception):
    """原型内所有受控错误的基类。"""


class RpcTimeout(MigrateError):
    """模拟跨库 RPC / 客户端调用超时。

    ``committed_on_server`` 由故障注入点如实填写：
    - False：故障发生在提交之前（或提交钩子中止），服务端事务已回滚；
    - True ：事务已经 durable commit，仅响应丢失。
    """

    def __init__(self, scope: str, message: str, *, committed_on_server: bool = False):
        super().__init__(f"[timeout:{scope}] {message}")
        self.scope = scope
        self.committed_on_server = committed_on_server


class VersionConflict(MigrateError):
    """乐观锁版本冲突：CAS 失败，当前事务回滚（什么都没提交）。"""

    def __init__(self, account_id: str, expected: int, actual: int):
        super().__init__(
            f"[version-conflict] account={account_id} expected_version={expected} "
            f"but actual={actual}（事务已回滚）"
        )
        self.account_id = account_id
        self.expected = expected
        self.actual = actual


class DedupConflict(MigrateError):
    """同一个去重凭据绑定了不同的业务操作（同键不同体）。

    这是迁移双写窗口里最危险的冲突：若放任两边各自提交，账本会多算、
    通知会多发。对账器据此定位失败方并做补偿回退。
    """

    def __init__(self, idem_key: str, existing_op: str, incoming_op: str, *, where: str = ""):
        super().__init__(
            f"[dedup-conflict] idem={idem_key} 已绑定 op={existing_op}"
            f"（{where}），拒绝再绑定 op={incoming_op}"
        )
        self.idem_key = idem_key
        self.existing_op = existing_op
        self.incoming_op = incoming_op
        self.where = where


class AccountNotFound(MigrateError):
    def __init__(self, account_id: str):
        super().__init__(f"[account-not-found] {account_id}")
        self.account_id = account_id
