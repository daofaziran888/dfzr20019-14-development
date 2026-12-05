"""离线批量补交办理的服务层兼容入口。

核心实现位于 :mod:`app.offline_backfill`（自带 sqlite 持久化与 HTTP 路由）。
本模块按 ``app.services`` 的命名习惯转出领域函数与 ``BackfillService`` 门面，
便于测试或其他服务以 ``from app.services.offline_backfill import ...`` 引用。
"""
from __future__ import annotations

from app.offline_backfill import (  # noqa: F401
    AGG_CONFIRMED,
    AGG_PENDING,
    ALIAS_PREFIXES,
    CANONICAL_PREFIX,
    DECISION_ACCEPT,
    DECISION_SUPPLEMENT,
    DB_ENV,
    QUALITY_BAD,
    QUALITY_OK,
    STATE_AVAILABLE,
    STATE_DUPLICATE,
    STATE_PENDING,
    STATE_SEALED,
    STATE_SUPPLEMENT_REQUESTED,
    STATE_SUPPLEMENTED,
    BackfillService,
    alias_router,
    backfill_service,
    catalog,
    collect_pending,
    confirm_aggregation,
    confirm_position,
    create_aggregation,
    database,
    decide_position,
    finalize_workbench_selection,
    get_aggregation,
    get_credential,
    get_position,
    get_receipt,
    list_aggregations,
    list_credentials,
    list_original_reports,
    list_positions,
    list_receipts,
    list_supplements,
    pick,
    reconcile,
    register_original_report,
    request_supplement,
    router,
    select_into_workbench_batch,
    submit_package,
    submit_supplement,
    submit_workbench_batch,
)

# 与注册表风格一致的单例别名。
service = backfill_service

__all__ = [
    "BackfillService", "backfill_service", "service", "router", "alias_router",
    "submit_package", "list_receipts", "get_receipt", "list_positions", "get_position",
    "decide_position", "confirm_position", "request_supplement", "submit_supplement",
    "list_supplements", "register_original_report", "list_original_reports", "reconcile",
    "create_aggregation", "list_aggregations", "get_aggregation", "confirm_aggregation",
    "collect_pending", "select_into_workbench_batch", "submit_workbench_batch",
    "finalize_workbench_selection", "list_credentials", "get_credential", "catalog",
    "database", "pick",
]
