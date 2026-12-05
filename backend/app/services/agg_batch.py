"""归集批次领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。

当归集批次携带离线补交选版凭据（``backfill_credential_no``）并被动作确认到
「已确认」时，顺带调用离线补交办理的落账逻辑：重新读取接收单可用位置、
冻结关联原采样序号的成员并出具交付凭据。该钩子只写补交库并返回批注，
workbench 行仍由基类事务统一持久化，避免跨事务嵌套写锁。
"""
from __future__ import annotations

from app.services.base import BaseModuleService


class AggBatchService(BaseModuleService):
    MODULE = "agg_batch"
    ENTITY = "归集批次"
    OPERATION_TERM = "生成批次"
    ACTION_HOLD = None
    LIST_FIELDS = ["覆盖桥段", "时间窗口", "采读数", "批次状态", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["覆盖桥段", "时间窗口", "采读数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"生成批次": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _run_action(self, entry_id: int, action: str):
        entry, message = super()._run_action(entry_id, action)
        if (
            entry is not None
            and entry.get("status") == "已确认"
            and entry.get("backfill_credential_no")
            and not entry.get("backfill_finalized")
        ):
            # 延迟导入：offline_backfill 依赖 store，避免服务注册表与特性模块间的导入环。
            from app.offline_backfill import finalize_workbench_selection

            annotation = finalize_workbench_selection(entry_id)
            if annotation:
                entry.update(annotation)
        return entry, message
