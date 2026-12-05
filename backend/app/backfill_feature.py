"""离线批量补交办理特性模块的兼容入口。

主实现位于 :mod:`app.offline_backfill`，路由已在 ``app.main`` 注册。
本模块按 ``dispatch_feature`` 的命名习惯重新导出领域函数与路由，
方便测试直接 ``from app.backfill_feature import submit_package, ...``。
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
    catalog,
    alias_router,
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
    reconcile,
    register_original_report,
    request_supplement,
    router,
    select_into_workbench_batch,
    submit_package,
    submit_supplement,
    submit_workbench_batch,
)

__all__ = [
    "router", "alias_router", "submit_package", "list_receipts", "get_receipt", "list_positions",
    "get_position", "decide_position", "confirm_position", "request_supplement",
    "submit_supplement", "list_supplements", "register_original_report",
    "list_original_reports", "reconcile", "create_aggregation", "list_aggregations",
    "get_aggregation", "confirm_aggregation", "collect_pending",
    "select_into_workbench_batch", "submit_workbench_batch",
    "finalize_workbench_selection", "list_credentials", "get_credential", "catalog",
    "database",
]
