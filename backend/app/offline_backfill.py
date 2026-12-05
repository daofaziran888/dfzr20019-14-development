"""离线批量补交办理：网关离线缓存整组带采样序号的读数，恢复后一次补交。

业务链路（与需求逐条对应）：

1. 网关恢复后把 12:00 等离线时段缓存的整组报文一次提交到 ``POST /api/offline-backfill/receipts``，
   系统生成一张「离线补交接收单」，每个缓存行成为一个「位置」，原样保留原值与原始报文。
2. 收件接口上的分析员逐条确认位置：``confirm`` 表示该位置可纳入归集（必须是合格行），
   ``request-supplement`` 表示需要向原网关补件。坏行（如单位缺失的 32 号）永远不能确认可用。
3. 补件 ``supplement`` 只按位置恢复对应行的当前内容，原始值/原因/同包其他报文一律不改写，
   补件历史逐笔留存。
4. 归集批次确认时重新读取接收单的可用位置，成员把有效输入关联到原采样序号；
   采样序号只在同一设备、同一采集周期内对账（三元组精确匹配）。
5. 同一（设备、采集周期、采样序号）行一旦落为有效读数，重交只标记重复、不再累加归集；
   接收单/批次支持包号幂等重放。
6. 归集批提交（已确认/已交付）后继续补报的行仍然可以接收，只会形成新的「待补归集」，
   不会悄悄写进已交付成员。
7. 临近提交的既有归集批次可通过 ``agg-batches/{id}/select`` 选入接收单的可用位置，
   生成带版本号的选版凭据（凭据正文明确说明该版本选择了哪个采样序号）；
   也可以直接创建一笔可办的待补归集（``aggregations``）。

存储沿用 dispatch_feature 的做法：独立 sqlite 文件、每次调用按 ``BACKFILL_DB`` 环境变量定位，
便于测试用临时库隔离；领域函数同时被 HTTP 路由和单元测试直接调用。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, Request

from app.store import store

CANONICAL_PREFIX = "/api/offline-backfill"
# 兼容不同命名习惯：短横线/下划线风格，以及「收件接口」/api/intake 前缀。
ALIAS_PREFIXES = (
    "/api/backfill",
    "/api/offline_backfill",
    "/api/intake/offline-backfill",
    "/api/intake/offline_backfill",
)
router = APIRouter(prefix=CANONICAL_PREFIX, tags=["离线批量补交"])

DB_ENV = "BACKFILL_DB"
DEFAULT_DB = "runtime/offline_backfill.sqlite3"

# 位置/接收单/归集的状态词均使用中文业务状态，同时提供英文别名读取。
STATE_PENDING = "待确认"          # 已收件、尚未逐条确认
STATE_AVAILABLE = "可用"         # 分析员确认可纳入归集（仅合格当前行可进入）
STATE_SUPPLEMENT_REQUESTED = "待补件"  # 已判定需要向原网关补件，等待重发
STATE_SUPPLEMENTED = "已补件"    # 补件已到且校验合格，等待分析员再次确认
STATE_DUPLICATE = "重复已落账"   # 同一三元组已有有效读数，重交行
STATE_SEALED = "已归集"          # 已进入确认/交付的归集批次

RECEIPT_STATUS_CONFIRMING = "确认中"
RECEIPT_STATUS_ALL_DECIDED = "逐条确认完成"
RECEIPT_STATUS_SUPPLEMENTING = "补件办理中"

AGG_PENDING = "待确认"
AGG_CONFIRMED = "已确认"

QUALITY_OK = "合格"
QUALITY_BAD = "坏行"

DECISION_ACCEPT = "accept"
DECISION_SUPPLEMENT = "supplement"

_ACCEPT_WORDS = {
    "accept", "confirm", "usable", "include", "available", "ok", "yes",
    "纳入归集", "确认可用", "可用", "确认", "采纳", "通过",
}
_SUPPLEMENT_WORDS = {
    "supplement", "resend", "replenish", "reissue", "makeup", "make_up",
    "补件", "补交", "补报", "向原网关补件", "需要补件", "要求补件", "重发",
}


# ---------------------------------------------------------------------------
# 存储
# ---------------------------------------------------------------------------

@contextmanager
def database():
    """打开补交库并完成建表；调用方在同一个事务内读写。"""
    path = Path(os.environ.get(DB_ENV, DEFAULT_DB))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS bf_receipts (
                id INTEGER PRIMARY KEY,
                receipt_no TEXT UNIQUE NOT NULL,
                package_no TEXT,
                gateway_id TEXT,
                cached_at TEXT,
                submitted_at REAL,
                period TEXT,
                device_id TEXT,
                status TEXT NOT NULL DEFAULT '待确认',
                content_hash TEXT,
                payload TEXT NOT NULL,
                replayed INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bf_positions (
                id INTEGER PRIMARY KEY,
                receipt_id INTEGER NOT NULL,
                position_no INTEGER NOT NULL,
                seq TEXT NOT NULL,
                device_id TEXT,
                period TEXT,
                collected_at TEXT,
                value TEXT,
                unit TEXT,
                raw_message TEXT,
                quality TEXT NOT NULL,
                reasons TEXT NOT NULL DEFAULT '[]',
                state TEXT NOT NULL DEFAULT '待确认',
                decision_code TEXT,
                decision TEXT,
                decision_by TEXT,
                decision_note TEXT,
                decided_at REAL,
                current_value TEXT,
                current_unit TEXT,
                current_message TEXT,
                current_collected_at TEXT,
                current_quality TEXT,
                current_reasons TEXT NOT NULL DEFAULT '[]',
                supplement_count INTEGER NOT NULL DEFAULT 0,
                duplicate INTEGER NOT NULL DEFAULT 0,
                duplicate_of INTEGER,
                effective_key TEXT,
                reading_ref TEXT,
                raw_reading_id INTEGER,
                selected_batch_id INTEGER,
                selected_version TEXT,
                selected_credential_no TEXT,
                agg_batch_ref TEXT,
                agg_member_id TEXT,
                updated_at REAL
            );
            CREATE INDEX IF NOT EXISTS bf_pos_receipt_idx ON bf_positions(receipt_id);
            CREATE INDEX IF NOT EXISTS bf_pos_seq_idx ON bf_positions(device_id, period, seq);
            CREATE TABLE IF NOT EXISTS bf_supplement_requests (
                id INTEGER PRIMARY KEY,
                request_no TEXT UNIQUE NOT NULL,
                receipt_id INTEGER NOT NULL,
                position_id INTEGER NOT NULL,
                gateway_id TEXT,
                reason TEXT,
                requested_by TEXT,
                note TEXT,
                status TEXT NOT NULL DEFAULT '待补件',
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bf_supplements (
                id INTEGER PRIMARY KEY,
                supplement_no TEXT UNIQUE NOT NULL,
                request_id INTEGER,
                receipt_id INTEGER NOT NULL,
                position_id INTEGER NOT NULL,
                gateway_id TEXT,
                payload TEXT NOT NULL,
                value TEXT,
                unit TEXT,
                collected_at TEXT,
                message TEXT,
                quality_after TEXT,
                reasons_after TEXT,
                received_at REAL NOT NULL,
                note TEXT
            );
            CREATE INDEX IF NOT EXISTS bf_sup_pos_idx ON bf_supplements(receipt_id, position_id);
            CREATE TABLE IF NOT EXISTS bf_aggregations (
                id INTEGER PRIMARY KEY,
                batch_no TEXT UNIQUE NOT NULL,
                kind TEXT NOT NULL DEFAULT 'offline_backfill',
                receipt_id INTEGER NOT NULL,
                receipt_no TEXT,
                period TEXT,
                device_id TEXT,
                status TEXT NOT NULL DEFAULT '待确认',
                version TEXT NOT NULL DEFAULT 'V1',
                scope_position_ids TEXT NOT NULL DEFAULT '[]',
                members TEXT NOT NULL DEFAULT '[]',
                credential_no TEXT,
                source_agg_batch_ref TEXT,
                created_by TEXT,
                created_at REAL NOT NULL,
                confirmed_at REAL
            );
            CREATE TABLE IF NOT EXISTS bf_credentials (
                id INTEGER PRIMARY KEY,
                credential_no TEXT UNIQUE NOT NULL,
                kind TEXT NOT NULL,
                target_type TEXT NOT NULL,
                target_ref TEXT NOT NULL,
                version TEXT NOT NULL,
                receipt_id INTEGER,
                receipt_no TEXT,
                selected TEXT NOT NULL DEFAULT '[]',
                excluded TEXT NOT NULL DEFAULT '[]',
                statement TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_by TEXT,
                created_at REAL NOT NULL,
                finalized_at REAL
            );
            CREATE INDEX IF NOT EXISTS bf_cred_target_idx ON bf_credentials(target_type, target_ref);
            CREATE TABLE IF NOT EXISTS bf_effective_ledger (
                key TEXT PRIMARY KEY,
                device_id TEXT NOT NULL,
                period TEXT NOT NULL,
                seq TEXT NOT NULL,
                receipt_id INTEGER,
                position_id INTEGER,
                reading_ref TEXT,
                raw_reading_id INTEGER,
                state TEXT NOT NULL DEFAULT '有效',
                aggregation_ref TEXT,
                member_id TEXT,
                first_seen_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bf_original_reports (
                id INTEGER PRIMARY KEY,
                report_no TEXT UNIQUE,
                device_id TEXT NOT NULL,
                period TEXT NOT NULL,
                seq TEXT NOT NULL,
                collected_at TEXT,
                value TEXT,
                unit TEXT,
                raw_message TEXT,
                received_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS bf_orig_triple_idx
                ON bf_original_reports(device_id, period, seq);
            """
        )
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 容错取值与校验
# ---------------------------------------------------------------------------

def _norm_key(name: str) -> str:
    return "".join(str(name).split()).replace("_", "").lower()


def pick(obj: Mapping[str, Any] | None, *names: str, default: Any = None) -> Any:
    """按候选键取值：先精确匹配，再做去空格/下划线/大小写归一匹配（兼容中英文契约）。"""
    if not isinstance(obj, Mapping):
        return default
    for name in names:
        if name in obj and obj[name] is not None and str(obj[name]).strip() != "":
            return obj[name]
    normalized = {_norm_key(k): v for k, v in obj.items() if isinstance(k, str)}
    for name in names:
        key = _norm_key(name)
        if key in normalized and normalized[key] is not None and str(normalized[key]).strip() != "":
            return normalized[key]
    return default


def text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return str(value).strip()


def canonical_key(device_id: str, period: str, seq: str) -> str:
    return f"{text(device_id)}|{text(period)}|{text(seq)}"


def normalize_decision(value: Any) -> str:
    raw = text(value)
    if raw.lower() in _ACCEPT_WORDS or raw in _ACCEPT_WORDS:
        return DECISION_ACCEPT
    if raw.lower() in _SUPPLEMENT_WORDS or raw in _SUPPLEMENT_WORDS:
        return DECISION_SUPPLEMENT
    raise HTTPException(
        status_code=422,
        detail={
            "message": f"未知的逐条确认决定：{raw!r}",
            "supported": ["confirm/纳入归集/确认可用", "supplement/需要补件"],
        },
    )


def validate_current(row: Mapping[str, Any], defaults: Mapping[str, Any] | None = None) -> list[str]:
    """按有效输入的最低契约校验当前内容，返回坏行原因列表；空列表即合格。"""
    defaults = defaults or {}
    reasons: list[str] = []
    seq = text(pick(row, "采样序号", "序号", "采样序号号", "seq", "seq_no", "sequence", "sample_seq"))
    device = text(pick(row, "设备编号", "设备", "网关设备", "传感器编号", "sensor_id", "device_id", "device")) \
        or text(pick(defaults, "device_id", "设备编号", "设备"))
    period = text(pick(row, "采集周期", "周期", "采集时段", "period", "collection_period", "window", "时间窗口")) \
        or text(pick(defaults, "period", "采集周期", "周期", "时间窗口"))
    value = pick(row, "数值", "读数", "值", "测量值", "value", "reading", "reading_value")
    unit = text(pick(row, "单位", "计量单位", "unit", "uom"))
    if not seq:
        reasons.append("采样序号缺失")
    if not device:
        reasons.append("设备编号缺失")
    if not period:
        reasons.append("采集周期缺失")
    if value is None or text(value) == "":
        reasons.append("数值缺失")
    if not unit:
        reasons.append("单位缺失")
    return reasons


def evaluate_row(row: Mapping[str, Any], defaults: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """把一条缓存行归一为位置记录所需的字段，并给出原始质量判定。"""
    defaults = defaults or {}
    seq = text(pick(row, "采样序号", "序号", "seq", "seq_no", "sequence", "sample_seq"))
    device = text(pick(row, "设备编号", "设备", "网关设备", "传感器编号", "sensor_id", "device_id", "device")) \
        or text(pick(defaults, "device_id", "设备编号", "设备"))
    period = text(pick(row, "采集周期", "周期", "采集时段", "period", "collection_period", "window", "时间窗口")) \
        or text(pick(defaults, "period", "采集周期", "周期", "时间窗口"))
    collected_at = text(pick(
        row, "采集时刻", "采集时间", "采样时刻", "观测时刻", "collected_at", "timestamp", "time",
    ))
    value_raw = pick(row, "数值", "读数", "值", "测量值", "value", "reading", "reading_value")
    value = text(value_raw)
    unit = text(pick(row, "单位", "计量单位", "unit", "uom"))
    raw_message = pick(row, "原始报文", "报文", "消息", "raw_message", "message", "payload")
    if raw_message is None:
        raw_message = row
    if not isinstance(raw_message, str):
        raw_message_text = json.dumps(raw_message, ensure_ascii=False, sort_keys=True)
    else:
        raw_message_text = raw_message
    reasons = validate_current(
        {"采样序号": seq, "设备编号": device, "采集周期": period,
         "数值": value if value != "" else None, "单位": unit},
    )
    position_no = pick(row, "位置号", "位置", "position_no", "position", "index", "line_no")
    try:
        position_no_int = int(str(position_no)) if position_no not in (None, "") else None
    except (TypeError, ValueError):
        position_no_int = None
    return {
        "position_no_hint": position_no_int,
        "seq": seq,
        "device_id": device,
        "period": period,
        "collected_at": collected_at,
        "value": value,
        "unit": unit,
        "raw_message": raw_message_text,
        "reasons": reasons,
        "quality": QUALITY_OK if not reasons else QUALITY_BAD,
        "effective_key": canonical_key(device, period, seq) if seq and device and period else "",
    }


def _canonical_rows_hash(rows: list[dict[str, Any]]) -> str:
    canonical = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# 序列化
# ---------------------------------------------------------------------------

def _loads_list(value: str | None) -> list[Any]:
    if not value:
        return []
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    except (json.JSONDecodeError, TypeError):
        return []


def _loads_dict(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, dict) else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def supplement_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "supplement_no": row["supplement_no"],
        "补件编号": row["supplement_no"],
        "request_id": row["request_id"],
        "receipt_id": row["receipt_id"],
        "position_id": row["position_id"],
        "gateway_id": row["gateway_id"],
        "网关编号": row["gateway_id"],
        "value": row["value"],
        "当前数值": row["value"],
        "unit": row["unit"],
        "当前单位": row["unit"],
        "collected_at": row["collected_at"],
        "采集时刻": row["collected_at"],
        "message": _loads_dict(row["message"]) if row["message"] else None,
        "quality_after": row["quality_after"],
        "补件后质量": row["quality_after"],
        "reasons_after": _loads_list(row["reasons_after"]),
        "补件后原因": _loads_list(row["reasons_after"]),
        "received_at": row["received_at"],
        "note": row["note"],
        "备注": row["note"],
    }


def position_to_dict(row: sqlite3.Row, conn: sqlite3.Connection | None = None) -> dict[str, Any]:
    reasons = _loads_list(row["reasons"])
    current_reasons = _loads_list(row["current_reasons"])
    supplements: list[dict[str, Any]] = []
    if conn is not None:
        sup_rows = conn.execute(
            "SELECT * FROM bf_supplements WHERE position_id=? ORDER BY id", (row["id"],)
        ).fetchall()
        supplements = [supplement_to_dict(s) for s in sup_rows]
    state = row["state"]
    data: dict[str, Any] = {
        "id": row["id"],
        "position_no": row["position_no"],
        "位置号": row["position_no"],
        "seq": row["seq"],
        "采样序号": row["seq"],
        "device_id": row["device_id"],
        "设备编号": row["device_id"],
        "period": row["period"],
        "采集周期": row["period"],
        "collected_at": row["collected_at"],
        "采集时刻": row["collected_at"],
        # 原值与原始报文永久保留，补件不会覆盖这两个字段。
        "value": row["value"],
        "原值": row["value"],
        "数值": row["value"],
        "unit": row["unit"],
        "单位": row["unit"],
        "raw_message": _loads_dict(row["raw_message"]) if _looks_like_json(row["raw_message"]) else row["raw_message"],
        "原始报文": _loads_dict(row["raw_message"]) if _looks_like_json(row["raw_message"]) else row["raw_message"],
        "quality": row["quality"],
        "原始质量": row["quality"],
        "reasons": reasons,
        "坏行原因": reasons,
        "reason": "；".join(reasons),
        "state": state,
        "status": state,
        "位置状态": state,
        "decision_code": row["decision_code"],
        "decision": row["decision"],
        "确认决定": row["decision"],
        "decision_by": row["decision_by"],
        "确认人": row["decision_by"],
        "decision_note": row["decision_note"],
        "确认备注": row["decision_note"],
        "decided_at": row["decided_at"],
        # 补件后的当前内容（随补件更新）。
        "current_value": row["current_value"],
        "当前数值": row["current_value"],
        "current_unit": row["current_unit"],
        "当前单位": row["current_unit"],
        "current_message": row["current_message"],
        "current_collected_at": row["current_collected_at"],
        "current_quality": row["current_quality"] or row["quality"],
        "当前质量": row["current_quality"] or row["quality"],
        "current_reasons": current_reasons,
        "当前原因": current_reasons,
        "supplement_count": row["supplement_count"],
        "补件次数": row["supplement_count"],
        "supplements": supplements,
        "补件记录": supplements,
        "duplicate": bool(row["duplicate"]),
        "重复行": bool(row["duplicate"]),
        "duplicate_of": row["duplicate_of"],
        "effective_key": row["effective_key"],
        "reading_ref": row["reading_ref"],
        "有效读数凭据": row["reading_ref"],
        "raw_reading_id": row["raw_reading_id"],
        "selected_batch_id": row["selected_batch_id"],
        "selected_version": row["selected_version"],
        "选择版本": row["selected_version"],
        "selected_credential_no": row["selected_credential_no"],
        "agg_batch_ref": row["agg_batch_ref"],
        "归集批次": row["agg_batch_ref"],
        "agg_member_id": row["agg_member_id"],
        "归集成员号": row["agg_member_id"],
        "updated_at": row["updated_at"],
        # 便捷判定：当前内容是否满足有效输入契约。
        "usable_now": state == STATE_AVAILABLE and not current_reasons and not row["duplicate"],
    }
    return data


def _looks_like_json(text_value: str | None) -> bool:
    if not text_value:
        return False
    stripped = text_value.strip()
    return stripped.startswith("{") or stripped.startswith("[")


def credential_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "credential_no": row["credential_no"],
        "凭据编号": row["credential_no"],
        "kind": row["kind"],
        "凭据类型": row["kind"],
        "target_type": row["target_type"],
        "target_ref": row["target_ref"],
        "归集批次": row["target_ref"],
        "version": row["version"],
        "版本": row["version"],
        "receipt_id": row["receipt_id"],
        "receipt_no": row["receipt_no"],
        "接收单编号": row["receipt_no"],
        "selected": _loads_list(row["selected"]),
        "selected_seqs": [item.get("seq") for item in _loads_list(row["selected"]) if isinstance(item, dict)],
        "excluded": _loads_list(row["excluded"]),
        "statement": row["statement"],
        "凭据说明": row["statement"],
        "payload": _loads_dict(row["payload"]),
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "finalized_at": row["finalized_at"],
    }


def aggregation_to_dict(row: sqlite3.Row, conn: sqlite3.Connection | None = None) -> dict[str, Any]:
    members = _loads_list(row["members"])
    cred = None
    if row["credential_no"] and conn is not None:
        cred_row = conn.execute(
            "SELECT * FROM bf_credentials WHERE credential_no=?", (row["credential_no"],)
        ).fetchone()
        if cred_row is not None:
            cred = credential_to_dict(cred_row)
    return {
        "id": row["id"],
        "batch_no": row["batch_no"],
        "归集批次编号": row["batch_no"],
        "kind": row["kind"],
        "receipt_id": row["receipt_id"],
        "receipt_no": row["receipt_no"],
        "接收单编号": row["receipt_no"],
        "period": row["period"],
        "采集周期": row["period"],
        "device_id": row["device_id"],
        "设备编号": row["device_id"],
        "status": row["status"],
        "批次状态": row["status"],
        "version": row["version"],
        "选择版本": row["version"],
        "scope_position_ids": _loads_list(row["scope_position_ids"]),
        "members": members,
        "成员数": len(members),
        "credential_no": row["credential_no"],
        "credential": cred,
        "凭据": cred,
        "source_agg_batch_ref": row["source_agg_batch_ref"],
        "来源归集批": row["source_agg_batch_ref"],
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "confirmed_at": row["confirmed_at"],
        "available_actions": ["confirm"] if row["status"] == AGG_PENDING else [],
    }


def receipt_to_dict(row: sqlite3.Row, conn: sqlite3.Connection) -> dict[str, Any]:
    pos_rows = conn.execute(
        "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (row["id"],)
    ).fetchall()
    positions = [position_to_dict(p, conn) for p in pos_rows]
    summary = {
        "positions": len(positions),
        "合格": sum(1 for p in positions if p["quality"] == QUALITY_OK),
        "坏行": sum(1 for p in positions if p["quality"] == QUALITY_BAD),
        "可用": sum(1 for p in positions if p["state"] == STATE_AVAILABLE),
        "待确认": sum(1 for p in positions if p["state"] == STATE_PENDING),
        "待补件": sum(1 for p in positions if p["state"] in (STATE_SUPPLEMENT_REQUESTED, STATE_SUPPLEMENTED)),
        "重复已落账": sum(1 for p in positions if p["duplicate"]),
        "已纳入归集": sum(1 for p in positions if p["agg_batch_ref"]),
    }
    return {
        "id": row["id"],
        "receipt_no": row["receipt_no"],
        "接收单编号": row["receipt_no"],
        "package_no": row["package_no"],
        "缓存包编号": row["package_no"],
        "gateway_id": row["gateway_id"],
        "网关编号": row["gateway_id"],
        "cached_at": row["cached_at"],
        "缓存时刻": row["cached_at"],
        "submitted_at": row["submitted_at"],
        "补交时刻": row["submitted_at"],
        "period": row["period"],
        "采集周期": row["period"],
        "device_id": row["device_id"],
        "设备编号": row["device_id"],
        "status": row["status"],
        "接收单状态": row["status"],
        "content_hash": row["content_hash"],
        "replayed": bool(row["replayed"]),
        "created_at": row["created_at"],
        "summary": summary,
        "positions": positions,
        "位置明细": positions,
    }


# ---------------------------------------------------------------------------
# 引用解析
# ---------------------------------------------------------------------------

def _resolve_receipt_conn(conn: sqlite3.Connection, ref: Any) -> sqlite3.Row:
    ref_text = text(ref)
    row = None
    if ref_text.isdigit():
        row = conn.execute("SELECT * FROM bf_receipts WHERE id=?", (int(ref_text),)).fetchone()
    if row is None:
        row = conn.execute(
            "SELECT * FROM bf_receipts WHERE receipt_no=? OR package_no=?",
            (ref_text, ref_text),
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail=f"离线补交接收单不存在：{ref!r}")
    return row


def _resolve_position_conn(
    conn: sqlite3.Connection, receipt_id: int, ref: Any
) -> sqlite3.Row:
    ref_text = text(ref)
    row = None
    if ref_text.isdigit():
        row = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? AND id=?",
            (receipt_id, int(ref_text)),
        ).fetchone()
        if row is None:
            row = conn.execute(
                "SELECT * FROM bf_positions WHERE receipt_id=? AND position_no=?",
                (receipt_id, int(ref_text)),
            ).fetchone()
    if row is None:
        row = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? AND seq=?",
            (receipt_id, ref_text),
        ).fetchone()
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"接收单 {receipt_id} 上找不到位置：{ref!r}（可用位置号/位置id/采样序号）",
        )
    return row


# ---------------------------------------------------------------------------
# 有效读数台账与原报对账（同一设备 + 同一采集周期 + 同一采样序号）
# ---------------------------------------------------------------------------

def _ledger_get_conn(conn: sqlite3.Connection, device: str, period: str, seq: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM bf_effective_ledger WHERE device_id=? AND period=? AND seq=?",
        (text(device), text(period), text(seq)),
    ).fetchone()


def reconcile(device_id: Any, period: Any, seq: Any) -> dict[str, Any]:
    """按三元组精确对账；不同设备/周期的同序号永远不会互相匹配。"""
    device, period, seq = text(device_id), text(period), text(seq)
    with database() as conn:
        ledger = _ledger_get_conn(conn, device, period, seq)
        original = conn.execute(
            "SELECT * FROM bf_original_reports WHERE device_id=? AND period=? AND seq=?",
            (device, period, seq),
        ).fetchone()
        same_seq_other_scope = conn.execute(
            "SELECT device_id, period, seq FROM bf_original_reports WHERE seq=? "
            "AND NOT (device_id=? AND period=?)",
            (seq, device, period),
        ).fetchall()
        return {
            "matched": ledger is not None or original is not None,
            "scope": {"device_id": device, "period": period, "seq": seq},
            "effective_reading": dict(ledger) if ledger else None,
            "原报": dict(original) if original else None,
            "same_seq_other_scope": [dict(r) for r in same_seq_other_scope],
            "rule": "采样序号仅与同一设备、同一采集周期的原报对账",
        }


def register_original_report(payload: Mapping[str, Any]) -> dict[str, Any]:
    """登记一条正常渠道收到的原报，供离线补交行按三元组对账。"""
    device = text(pick(payload, "设备编号", "设备", "传感器编号", "device_id", "device"))
    period = text(pick(payload, "采集周期", "周期", "时间窗口", "period"))
    seq = text(pick(payload, "采样序号", "序号", "seq", "sequence"))
    if not (device and period and seq):
        raise HTTPException(422, detail="原报必须包含 设备编号、采集周期、采样序号")
    value = text(pick(payload, "数值", "值", "value"))
    unit = text(pick(payload, "单位", "unit"))
    collected_at = text(pick(payload, "采集时刻", "采集时间", "collected_at"))
    message = pick(payload, "原始报文", "报文", "raw_message", "message", default=payload)
    message_text = message if isinstance(message, str) else json.dumps(message, ensure_ascii=False)
    with database() as conn:
        exists = conn.execute(
            "SELECT id FROM bf_original_reports WHERE device_id=? AND period=? AND seq=?",
            (device, period, seq),
        ).fetchone()
        if exists:
            row = conn.execute("SELECT * FROM bf_original_reports WHERE id=?", (exists["id"],)).fetchone()
            return {"ok": True, "replayed": True, "report": dict(row)}
        cur = conn.execute(
            "INSERT INTO bf_original_reports(report_no,device_id,period,seq,collected_at,value,unit,"
            "raw_message,received_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (text(pick(payload, "report_no", "原报编号", default=f"ORIG-{uuid4().hex[:10].upper()}")),
             device, period, seq, collected_at, value, unit, message_text, time.time()),
        )
        row = conn.execute("SELECT * FROM bf_original_reports WHERE id=?", (cur.lastrowid,)).fetchone()
        return {"ok": True, "replayed": False, "report": dict(row)}


def list_original_reports() -> list[dict[str, Any]]:
    with database() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT * FROM bf_original_reports ORDER BY id DESC LIMIT 500"
        ).fetchall()]


def _land_raw_reading(position: dict[str, Any], receipt: dict[str, Any]) -> int | None:
    """把确认可用的位置登记到既有「原始读数」模块，返回 workbench raw_reading 行 id。

    失败不影响补交主流程；这是跨模块的可见性补充，去重键为补交三元组。
    """
    try:
        from app.services.raw_reading import RawReadingService

        service = RawReadingService()
        rows = store.rows("raw_reading")
        backfill_key = position["effective_key"]
        for row in rows:
            if row.get("backfill_key") == backfill_key and row.get("backfill_receipt_no") == receipt["receipt_no"]:
                return int(row["id"])
        entry, _missing = service.create_entry({
            "传感器编号": position["device_id"],
            "采集时刻": position["collected_at"] or receipt["cached_at"] or time.strftime("%Y-%m-%d %H:%M:%S"),
            "数值": position["current_value"] or position["value"],
            "单位": position["current_unit"] or position["unit"],
            "登记编号": f"BF-{receipt['receipt_no']}-{position['seq']}",
            "备注说明": f"离线补交有效读数；原采样序号 {position['seq']}；接收单 {receipt['receipt_no']}",
        })
        if entry is None:
            return None
        # 附加补交关联字段（通用列表会原样返回整行）。
        with store.edit("raw_reading"):
            live = store.find("raw_reading", entry["id"])
            if live is not None:
                live.update({
                    "采样序号": position["seq"],
                    "采集周期": position["period"],
                    "backfill_key": backfill_key,
                    "backfill_receipt_no": receipt["receipt_no"],
                    "backfill_position_id": position["id"],
                    "backfill_credential_no": position.get("selected_credential_no"),
                })
        return int(entry["id"])
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 1) 整组补交：生成接收单与位置
# ---------------------------------------------------------------------------

def submit_package(payload: Mapping[str, Any]) -> dict[str, Any]:
    """接收网关恢复后一次提交的整组缓存；幂等键为缓存包编号。"""
    if not isinstance(payload, Mapping):
        raise HTTPException(422, detail="补交报文必须是 JSON 对象")
    rows = pick(payload, "rows", "positions", "items", "records", "readings", "data",
                "缓存行", "位置明细", "明细", "报文组", default=[])
    if isinstance(rows, Mapping):
        rows = list(rows.values())
    if not isinstance(rows, list) or not rows:
        raise HTTPException(422, detail="补交包缺少整组缓存行（rows/缓存行），至少需要一条带采样序号的读数")
    if any(not isinstance(r, Mapping) for r in rows):
        raise HTTPException(422, detail="缓存行必须是对象数组")

    package_no = text(pick(payload, "package_no", "缓存包编号", "包编号", "缓存包号", "batch_no")) or None
    receipt_no = text(pick(payload, "receipt_no", "接收单编号", "接收单号")) or None
    gateway_id = text(pick(payload, "gateway_id", "网关编号", "网关", "gateway"))
    cached_at = text(pick(payload, "cached_at", "缓存时刻", "离线缓存时刻", "缓存时间", "cached_time"))
    submitted_at = pick(payload, "submitted_at", "补交时刻", "提交时刻", default=time.time())
    try:
        submitted_ts = float(submitted_at) if submitted_at not in (None, "") else time.time()
    except (TypeError, ValueError):
        submitted_ts = time.time()
    group_defaults = {
        "device_id": text(pick(payload, "device_id", "设备编号", "设备", "sensor_id")),
        "period": text(pick(payload, "period", "采集周期", "周期", "时间窗口", "window")),
    }

    evaluated = [evaluate_row(row, group_defaults) for row in rows]
    content_hash = _canonical_rows_hash([dict(r) for r in rows])
    envelope = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    now = time.time()

    with database() as conn:
        if package_no:
            existing = conn.execute(
                "SELECT * FROM bf_receipts WHERE package_no=?", (package_no,)
            ).fetchone()
            if existing is not None:
                if existing["content_hash"] != content_hash:
                    raise HTTPException(
                        status_code=409,
                        detail=f"缓存包编号 {package_no} 已用于另一份内容不同的补交包",
                    )
                conn.execute(
                    "UPDATE bf_receipts SET replayed=1 WHERE id=?", (existing["id"],)
                )
                return receipt_to_dict(conn.execute(
                    "SELECT * FROM bf_receipts WHERE id=?", (existing["id"],)
                ).fetchone(), conn)

        cur = conn.execute(
            "INSERT INTO bf_receipts(receipt_no,package_no,gateway_id,cached_at,submitted_at,period,"
            "device_id,status,content_hash,payload,replayed,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,0,?)",
            (receipt_no or f"BF-RCP-NEW-{uuid4().hex[:8].upper()}", package_no, gateway_id,
             cached_at, submitted_ts, group_defaults["period"], group_defaults["device_id"],
             STATE_PENDING, content_hash, envelope, now),
        )
        receipt_id = cur.lastrowid
        if not receipt_no:
            receipt_no = f"BF-RCP-{receipt_id:05d}"
            conn.execute("UPDATE bf_receipts SET receipt_no=? WHERE id=?", (receipt_no, receipt_id))

        # 行级重交对账：同一三元组已落为有效读数时，新位置直接标记重复，不进入可归集集合。
        for index, item in enumerate(evaluated, start=1):
            position_no = item["position_no_hint"] or index
            duplicate_of = None
            duplicate = 0
            if item["effective_key"]:
                ledger = _ledger_get_conn(conn, item["device_id"], item["period"], item["seq"])
                if ledger is not None and ledger["state"] in ("有效", STATE_AVAILABLE, STATE_SEALED, AGG_CONFIRMED):
                    duplicate = 1
                    duplicate_of = ledger["position_id"]
            conn.execute(
                "INSERT INTO bf_positions(receipt_id,position_no,seq,device_id,period,collected_at,"
                "value,unit,raw_message,quality,reasons,state,current_value,current_unit,"
                "current_message,current_collected_at,current_quality,current_reasons,duplicate,"
                "duplicate_of,effective_key,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (receipt_id, position_no, item["seq"], item["device_id"], item["period"],
                 item["collected_at"], item["value"], item["unit"], item["raw_message"],
                 item["quality"], json.dumps(item["reasons"], ensure_ascii=False),
                 STATE_DUPLICATE if duplicate else STATE_PENDING,
                 item["value"], item["unit"], item["raw_message"], item["collected_at"],
                 item["quality"], json.dumps(item["reasons"], ensure_ascii=False),
                 duplicate, duplicate_of, item["effective_key"], now),
            )

        row = conn.execute("SELECT * FROM bf_receipts WHERE id=?", (receipt_id,)).fetchone()
        return receipt_to_dict(row, conn)


def list_receipts(limit: int = 100) -> list[dict[str, Any]]:
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM bf_receipts ORDER BY id DESC LIMIT ?", (max(1, min(limit, 1000)),)
        ).fetchall()
        return [receipt_to_dict(r, conn) for r in rows]


def get_receipt(ref: Any) -> dict[str, Any]:
    with database() as conn:
        return receipt_to_dict(_resolve_receipt_conn(conn, ref), conn)


def list_positions(receipt_ref: Any) -> list[dict[str, Any]]:
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        rows = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id",
            (receipt["id"],),
        ).fetchall()
        return [position_to_dict(r, conn) for r in rows]


def get_position(receipt_ref: Any, position_ref: Any) -> dict[str, Any]:
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        return position_to_dict(_resolve_position_conn(conn, receipt["id"], position_ref), conn)


def _refresh_receipt_status(conn: sqlite3.Connection, receipt_id: int) -> None:
    rows = conn.execute("SELECT state FROM bf_positions WHERE receipt_id=?", (receipt_id,)).fetchall()
    states = [r["state"] for r in rows]
    if not states:
        status = STATE_PENDING
    elif any(s == STATE_PENDING for s in states):
        status = RECEIPT_STATUS_CONFIRMING if any(s != STATE_PENDING for s in states) else STATE_PENDING
    elif any(s in (STATE_SUPPLEMENT_REQUESTED, STATE_SUPPLEMENTED) for s in states):
        status = RECEIPT_STATUS_SUPPLEMENTING
    elif all(s in (STATE_AVAILABLE, STATE_DUPLICATE) for s in states):
        status = RECEIPT_STATUS_ALL_DECIDED
    else:
        status = RECEIPT_STATUS_CONFIRMING
    conn.execute("UPDATE bf_receipts SET status=? WHERE id=?", (status, receipt_id))


# ---------------------------------------------------------------------------
# 2) 分析员逐条确认：可用 / 需要补件
# ---------------------------------------------------------------------------

def decide_position(
    receipt_ref: Any,
    position_ref: Any,
    decision: Any,
    *,
    operator: str | None = None,
    note: str | None = None,
) -> dict[str, Any]:
    code = normalize_decision(decision)
    operator_text = text(operator) or "分析员"
    note_text = text(note) or None
    now = time.time()
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        pos = _resolve_position_conn(conn, receipt["id"], position_ref)
        if pos["agg_batch_ref"]:
            raise HTTPException(
                status_code=409,
                detail=f"位置 {pos['seq']} 已交付归集批次 {pos['agg_batch_ref']}，成员不可改写；"
                       "后续补报请走新的待补归集",
            )
        if code == DECISION_ACCEPT:
            current_reasons = _loads_list(pos["current_reasons"])
            if pos["duplicate"]:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "message": f"采样序号 {pos['seq']} 已作为有效读数落账（位置 {pos['duplicate_of']}），"
                                   "同一行重交不能累加归集",
                        "code": "duplicate_effective_row",
                        "duplicate_of": pos["duplicate_of"],
                    },
                )
            if current_reasons:
                # 32 号这类坏行的硬约束：未经补件修复，绝不能成为有效输入。
                raise HTTPException(
                    status_code=409,
                    detail={
                        "message": f"位置 {pos['position_no']}（采样序号 {pos['seq']}）是坏行："
                                   f"{'、'.join(current_reasons)}；请先向原网关补件修复后再确认可用",
                        "code": "bad_row_not_usable",
                        "reasons": current_reasons,
                        "position_id": pos["id"],
                    },
                )
            if pos["state"] == STATE_AVAILABLE:
                updated = conn.execute(
                    "SELECT * FROM bf_positions WHERE id=?", (pos["id"],)
                ).fetchone()
                return {"ok": True, "replayed": True,
                        "message": f"采样序号 {pos['seq']} 已确认可用，无需重复确认",
                        "position": position_to_dict(updated, conn)}
            # 落为有效读数：生成有效读数凭据并写入三元组台账，后续同键重交据此去重。
            key = pos["effective_key"] or canonical_key(pos["device_id"], pos["period"], pos["seq"])
            reading_ref = f"EFF-READ-{pos['id']:06d}"
            conn.execute(
                "UPDATE bf_positions SET state=?, decision_code=?, decision=?, decision_by=?, "
                "decision_note=?, decided_at=?, reading_ref=?, updated_at=? WHERE id=?",
                (STATE_AVAILABLE, DECISION_ACCEPT, "纳入归集（确认可用）", operator_text,
                 note_text, now, reading_ref, now, pos["id"]),
            )
            conn.execute(
                "INSERT INTO bf_effective_ledger(key,device_id,period,seq,receipt_id,position_id,"
                "reading_ref,state,first_seen_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET state=excluded.state, reading_ref=excluded.reading_ref, "
                "updated_at=excluded.updated_at",
                (key, pos["device_id"], pos["period"], pos["seq"], receipt["id"], pos["id"],
                 reading_ref, "有效", now, now),
            )
            updated = conn.execute("SELECT * FROM bf_positions WHERE id=?", (pos["id"],)).fetchone()
            position_dict = position_to_dict(updated, conn)

        else:  # DECISION_SUPPLEMENT
            request_no = f"BF-SUPR-{uuid4().hex[:10].upper()}"
            cur = conn.execute(
                "INSERT INTO bf_supplement_requests(request_no,receipt_id,position_id,gateway_id,"
                "reason,requested_by,note,status,created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (request_no, receipt["id"], pos["id"], receipt["gateway_id"],
                 "；".join(_loads_list(pos["current_reasons"])) or "分析员要求向原网关补件",
                 operator_text, note_text, "待补件", now),
            )
            conn.execute(
                "UPDATE bf_positions SET state=?, decision_code=?, decision=?, decision_by=?, "
                "decision_note=?, decided_at=?, updated_at=? WHERE id=?",
                (STATE_SUPPLEMENT_REQUESTED, DECISION_SUPPLEMENT, "向原网关补件", operator_text,
                 note_text, now, now, pos["id"]),
            )
            request_row = conn.execute(
                "SELECT * FROM bf_supplement_requests WHERE id=?", (cur.lastrowid,)
            ).fetchone()
            updated = conn.execute("SELECT * FROM bf_positions WHERE id=?", (pos["id"],)).fetchone()
            position_dict = position_to_dict(updated, conn)
            _refresh_receipt_status(conn, receipt["id"])
            return {
                "ok": True,
                "message": f"位置 {pos['position_no']}（采样序号 {pos['seq']}）已登记向原网关补件",
                "supplement_request": dict(request_row),
                "补件请求单": dict(request_row),
                "position": position_dict,
                "receipt": receipt_to_dict(
                    conn.execute("SELECT * FROM bf_receipts WHERE id=?", (receipt["id"],)).fetchone(),
                    conn,
                ),
            }

        _refresh_receipt_status(conn, receipt["id"])

    # 跨模块登记原始读数（在补交事务提交后执行；失败不影响主流程）。
    receipt_dict = get_receipt(receipt_ref)
    raw_reading_id = _land_raw_reading(position_dict, receipt_dict)
    if raw_reading_id is not None and position_dict.get("raw_reading_id") != raw_reading_id:
        with database() as conn:
            conn.execute(
                "UPDATE bf_positions SET raw_reading_id=? WHERE id=?", (raw_reading_id, position_dict["id"])
            )
            conn.execute(
                "UPDATE bf_effective_ledger SET raw_reading_id=? WHERE position_id=?",
                (raw_reading_id, position_dict["id"]),
            )
        position_dict["raw_reading_id"] = raw_reading_id
    return {
        "ok": True,
        "message": f"采样序号 {position_dict['seq']} 已确认可用，可纳入归集并关联原采样序号",
        "position": position_dict,
        "receipt": get_receipt(receipt_ref),
    }


def confirm_position(receipt_ref: Any, position_ref: Any, *, operator: str | None = None,
                     note: str | None = None) -> dict[str, Any]:
    return decide_position(receipt_ref, position_ref, DECISION_ACCEPT, operator=operator, note=note)


def request_supplement(receipt_ref: Any, position_ref: Any, *, operator: str | None = None,
                       note: str | None = None, reason: str | None = None) -> dict[str, Any]:
    if reason:
        note = f"{note}；补件原因：{reason}" if note else reason
    return decide_position(
        receipt_ref, position_ref, DECISION_SUPPLEMENT, operator=operator, note=note,
    )


# ---------------------------------------------------------------------------
# 3) 原网关补件：只恢复相应位置，同包报文不改写
# ---------------------------------------------------------------------------

def submit_supplement(
    receipt_ref: Any,
    position_ref: Any,
    payload: Mapping[str, Any],
    *,
    supplement_no: str | None = None,
    gateway_id: str | None = None,
    auto_confirm: bool = False,
    note: str | None = None,
) -> dict[str, Any]:
    if not isinstance(payload, Mapping):
        raise HTTPException(422, detail="补件报文必须是 JSON 对象")
    now = time.time()
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        pos = _resolve_position_conn(conn, receipt["id"], position_ref)
        if pos["agg_batch_ref"]:
            raise HTTPException(
                status_code=409,
                detail=f"位置 {pos['seq']} 已交付 {pos['agg_batch_ref']}；补件不能改写已交付成员，"
                       "请按新补报行接收并形成待补归集",
            )

        # 补件内容既可平铺，也可放在 row/报文 嵌套键里。
        row_payload = payload.get("row") if isinstance(payload.get("row"), Mapping) else payload

        # 先按补件报文自身归一，校验它没有把别的位置的序号/设备/周期写进来。
        incoming = evaluate_row(row_payload, {
            "device_id": pos["device_id"], "period": pos["period"],
        })
        if incoming["seq"] and incoming["seq"] != pos["seq"]:
            raise HTTPException(409, detail={
                "message": f"补件采样序号 {incoming['seq']} 与目标位置序号 {pos['seq']} 不一致",
                "code": "supplement_seq_mismatch",
            })
        if incoming["device_id"] and incoming["device_id"] != pos["device_id"]:
            raise HTTPException(409, detail="补件设备与目标位置设备不一致，不能跨设备补件")
        if incoming["period"] and incoming["period"] != pos["period"]:
            raise HTTPException(409, detail="补件采集周期与目标位置周期不一致，不能跨周期补件")

        # 补件只恢复该位置的内容字段；身份三元组以目标位置为准，补件报文不必重复携带序号。
        merged_row = {
            "采样序号": pos["seq"],
            "设备编号": pos["device_id"],
            "采集周期": pos["period"],
            "采集时刻": pos["collected_at"],
            "数值": pos["value"],
            "单位": pos["unit"],
            **dict(row_payload),
        }
        corrected = evaluate_row(merged_row, {
            "device_id": pos["device_id"], "period": pos["period"],
        })

        request_row = conn.execute(
            "SELECT * FROM bf_supplement_requests WHERE position_id=? AND status='待补件' "
            "ORDER BY id DESC LIMIT 1", (pos["id"],),
        ).fetchone()
        sup_no = supplement_no or text(pick(payload, "supplement_no", "补件编号", "补件单号")) \
            or f"BF-SUP-{uuid4().hex[:10].upper()}"
        message_text = corrected["raw_message"]
        cur = conn.execute(
            "INSERT INTO bf_supplements(supplement_no,request_id,receipt_id,position_id,gateway_id,"
            "payload,value,unit,collected_at,message,quality_after,reasons_after,received_at,note) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sup_no, request_row["id"] if request_row else None, receipt["id"], pos["id"],
             gateway_id or text(pick(payload, "gateway_id", "网关编号")) or receipt["gateway_id"],
             json.dumps(payload, ensure_ascii=False, sort_keys=True),
             corrected["value"] or pos["value"],
             corrected["unit"], corrected["collected_at"] or pos["collected_at"],
             message_text, corrected["quality"],
             json.dumps(corrected["reasons"], ensure_ascii=False), now, note),
        )
        # 关键：只更新 current_* 与补件计数；value/unit/raw_message/reasons/quality 原始列不动。
        new_state = STATE_AVAILABLE if auto_confirm and not corrected["reasons"] else (
            STATE_PENDING if not corrected["reasons"] else STATE_SUPPLEMENT_REQUESTED
        )
        conn.execute(
            "UPDATE bf_positions SET current_value=?, current_unit=?, current_message=?, "
            "current_collected_at=?, current_quality=?, current_reasons=?, supplement_count="
            "supplement_count+1, state=?, updated_at=? WHERE id=?",
            (corrected["value"] or pos["value"], corrected["unit"], message_text,
             corrected["collected_at"] or pos["collected_at"], corrected["quality"],
             json.dumps(corrected["reasons"], ensure_ascii=False), new_state, now, pos["id"]),
        )
        if request_row is not None:
            conn.execute(
                "UPDATE bf_supplement_requests SET status=? WHERE id=?",
                (("补件已到" if not corrected["reasons"] else "补件仍不合格"), request_row["id"]),
            )
        if auto_confirm and not corrected["reasons"]:
            key = pos["effective_key"] or canonical_key(pos["device_id"], pos["period"], pos["seq"])
            conn.execute(
                "INSERT INTO bf_effective_ledger(key,device_id,period,seq,receipt_id,position_id,"
                "reading_ref,state,first_seen_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET state='有效', updated_at=excluded.updated_at",
                (key, pos["device_id"], pos["period"], pos["seq"], receipt["id"], pos["id"],
                 f"EFF-READ-{pos['id']:06d}", "有效", now, now),
            )
        _refresh_receipt_status(conn, receipt["id"])
        sup_row = conn.execute("SELECT * FROM bf_supplements WHERE id=?", (cur.lastrowid,)).fetchone()
        pos_row = conn.execute("SELECT * FROM bf_positions WHERE id=?", (pos["id"],)).fetchone()
        result = {
            "ok": not corrected["reasons"],
            "message": (
                f"位置 {pos['seq']} 的补件已恢复（仅该位置）；原始值与原因保留，同包其他报文未改写"
                if not corrected["reasons"]
                else f"补件仍有问题：{'、'.join(corrected['reasons'])}；坏行原值与原因继续保留"
            ),
            "supplement": supplement_to_dict(sup_row),
            "补件记录": supplement_to_dict(sup_row),
            "position": position_to_dict(pos_row, conn),
            "original_preserved": {
                "value": pos["value"],
                "unit": pos["unit"],
                "raw_message": _loads_dict(pos["raw_message"]) if _looks_like_json(pos["raw_message"]) else pos["raw_message"],
                "reasons": _loads_list(pos["reasons"]),
            },
        }
    if auto_confirm and not corrected["reasons"]:
        receipt_dict = get_receipt(receipt_ref)
        pos_dict = get_position(receipt_ref, position_ref)
        raw_id = _land_raw_reading(pos_dict, receipt_dict)
        if raw_id is not None:
            with database() as conn:
                conn.execute("UPDATE bf_positions SET raw_reading_id=? WHERE id=?",
                             (raw_id, pos_dict["id"]))
    return result


def list_supplements(receipt_ref: Any | None = None) -> list[dict[str, Any]]:
    with database() as conn:
        if receipt_ref is None:
            rows = conn.execute("SELECT * FROM bf_supplements ORDER BY id DESC LIMIT 500").fetchall()
        else:
            receipt = _resolve_receipt_conn(conn, receipt_ref)
            rows = conn.execute(
                "SELECT * FROM bf_supplements WHERE receipt_id=? ORDER BY id DESC", (receipt["id"],)
            ).fetchall()
        return [supplement_to_dict(r) for r in rows]


# ---------------------------------------------------------------------------
# 4) 归集：可用位置 -> 带原采样序号关联的归集批次 / 选版凭据
# ---------------------------------------------------------------------------

def _member_from_position(p: dict[str, Any]) -> dict[str, Any]:
    return {
        "member_id": f"M-{p['id']:06d}",
        "position_id": p["id"],
        "position_no": p["position_no"],
        "receipt_id": None,  # 由调用方按接收单补齐
        "seq": p["seq"],
        "采样序号": p["seq"],
        "device_id": p["device_id"],
        "设备编号": p["device_id"],
        "period": p["period"],
        "采集周期": p["period"],
        "collected_at": p["collected_at"],
        "采集时刻": p["collected_at"],
        "value": p["current_value"] or p["value"],
        "数值": p["current_value"] or p["value"],
        "unit": p["current_unit"] or p["unit"],
        "单位": p["current_unit"] or p["unit"],
        "reading_ref": p.get("reading_ref") or f"EFF-READ-{p['id']:06d}",
        "raw_reading_id": p.get("raw_reading_id"),
        "source": "offline_backfill",
    }


def _build_statement(*, batch_label: str, version: str, receipt_no: str,
                     selected: list[dict[str, Any]], excluded: list[dict[str, Any]]) -> str:
    seq_text = "、".join(
        f"{m.get('采样序号') or m.get('seq')}号（设备 {m.get('设备编号') or m.get('device_id')}，"
        f"周期 {m.get('采集周期') or m.get('period')}）" for m in selected
    ) or "无"
    parts = [f"归集版本 {version}（{batch_label}）依据离线补交接收单 {receipt_no} 的可用位置进行选择，"
             f"本版纳入的原采样序号：{seq_text}。"]
    if excluded:
        bad_text = "、".join(
            f"{e.get('seq')}号（{'、'.join(e.get('reasons') or [])}）" for e in excluded
        )
        parts.append(f"未纳入的坏行/不可用位置：{bad_text}，坏行不作为有效输入。")
    parts.append("成员均关联同一设备、同一采集周期的原采样序号，重复行不累加。")
    return "".join(parts)


def _excluded_snapshot(positions: list[dict[str, Any]], selected_ids: set[int]) -> list[dict[str, Any]]:
    excluded = []
    for p in positions:
        if p["id"] in selected_ids:
            continue
        reasons = p.get("current_reasons") or p.get("reasons") or []
        if p["duplicate"]:
            reasons = reasons + ["同一行已落为有效读数（重交不累加）"]
        if p["state"] not in (STATE_AVAILABLE,):
            reasons = reasons + [f"位置状态：{p['state']}"]
        if reasons:
            excluded.append({
                "position_id": p["id"], "position_no": p["position_no"],
                "seq": p["seq"], "device_id": p["device_id"], "period": p["period"],
                "state": p["state"], "reasons": reasons,
            })
    return excluded


def _insert_credential_conn(
    conn: sqlite3.Connection, *, kind: str, target_type: str, target_ref: str, version: str,
    receipt: sqlite3.Row, selected: list[dict[str, Any]], excluded: list[dict[str, Any]],
    created_by: str | None, finalized: bool = False,
) -> dict[str, Any]:
    now = time.time()
    statement = _build_statement(
        batch_label=target_ref, version=version, receipt_no=receipt["receipt_no"],
        selected=selected, excluded=excluded,
    )
    payload = {
        "kind": kind, "target_type": target_type, "target_ref": target_ref, "version": version,
        "receipt_no": receipt["receipt_no"], "selected": selected, "excluded": excluded,
        "statement": statement,
    }
    cur = conn.execute(
        "INSERT INTO bf_credentials(credential_no,kind,target_type,target_ref,version,receipt_id,"
        "receipt_no,selected,excluded,statement,payload,created_by,created_at,finalized_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (f"BF-CRED-NEW-{uuid4().hex[:8].upper()}", kind, target_type, target_ref, version,
         receipt["id"], receipt["receipt_no"],
         json.dumps(selected, ensure_ascii=False), json.dumps(excluded, ensure_ascii=False),
         statement, json.dumps(payload, ensure_ascii=False), created_by, now,
         now if finalized else None),
    )
    cred_id = cur.lastrowid
    cred_no = f"BF-CRED-{cred_id:05d}"
    conn.execute("UPDATE bf_credentials SET credential_no=? WHERE id=?", (cred_no, cred_id))
    row = conn.execute("SELECT * FROM bf_credentials WHERE id=?", (cred_id,)).fetchone()
    return credential_to_dict(row)


def create_aggregation(
    receipt_ref: Any,
    position_refs: list[Any] | None = None,
    *,
    batch_no: str | None = None,
    created_by: str | None = None,
    version: str = "V1",
) -> dict[str, Any]:
    """从接收单当前确认可用的位置创建一笔「待补归集」（可继续确认办理）。"""
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        all_pos_rows = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (receipt["id"],)
        ).fetchall()
        all_positions = [position_to_dict(r, conn) for r in all_pos_rows]

        if position_refs:
            chosen = []
            for ref in position_refs:
                row = _resolve_position_conn(conn, receipt["id"], ref)
                chosen.append(position_to_dict(row, conn))
        else:
            chosen = [p for p in all_positions if p["state"] == STATE_AVAILABLE and not p["duplicate"]]

        # 已被其他已确认批次交付的键不能再进入新批次（重交不累加）。
        eligible: list[dict[str, Any]] = []
        for p in chosen:
            ledger = _ledger_get_conn(conn, p["device_id"], p["period"], p["seq"]) if p["effective_key"] else None
            if ledger is not None and ledger["state"] == AGG_CONFIRMED and ledger["aggregation_ref"]:
                raise HTTPException(409, detail={
                    "message": f"采样序号 {p['seq']} 已在归集批 {ledger['aggregation_ref']} 中交付，"
                               "不能重复归集",
                    "code": "already_aggregated", "aggregation_ref": ledger["aggregation_ref"],
                })
            if p["state"] != STATE_AVAILABLE or p["duplicate"] or p["current_reasons"]:
                raise HTTPException(409, detail={
                    "message": f"位置 {p['position_no']}（序号 {p['seq']}）当前不是可用合格位置，不能纳入归集",
                    "code": "position_not_available", "state": p["state"],
                    "reasons": p["current_reasons"] or p["reasons"],
                })
            eligible.append(p)
        if not eligible:
            raise HTTPException(409, detail="接收单当前没有可纳入归集的可用位置（请先逐条确认或完成补件）")

        scope_ids = [p["id"] for p in eligible]
        # 显式指定位置时，确认只复核这些位置；默认整单归集时 scope 留空，
        # 确认时按规则重新读取接收单「当前可用位置」（含创建后补件修复或新确认的行）。
        scope_stored = scope_ids if position_refs else []
        cur = conn.execute(
            "INSERT INTO bf_aggregations(batch_no,kind,receipt_id,receipt_no,period,device_id,"
            "status,version,scope_position_ids,members,credential_no,created_by,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (batch_no or f"BF-AGG-NEW-{uuid4().hex[:8].upper()}", "offline_backfill",
             receipt["id"], receipt["receipt_no"], receipt["period"], receipt["device_id"],
             AGG_PENDING, version, json.dumps(scope_stored), "[]", None, created_by or "分析员", time.time()),
        )
        batch_id = cur.lastrowid
        if not batch_no:
            batch_no = f"BF-AGG-{batch_id:05d}"
            conn.execute("UPDATE bf_aggregations SET batch_no=? WHERE id=?", (batch_no, batch_id))

        members = []
        for p in eligible:
            m = _member_from_position(p)
            m["receipt_id"] = receipt["id"]
            members.append(m)
            conn.execute(
                "UPDATE bf_positions SET selected_batch_id=?, selected_version=?, updated_at=? WHERE id=?",
                (batch_id, version, time.time(), p["id"]),
            )
        excluded = _excluded_snapshot(all_positions, set(scope_ids))
        cred = _insert_credential_conn(
            conn, kind="选版凭据", target_type="backfill_aggregation", target_ref=batch_no,
            version=version, receipt=receipt, selected=members, excluded=excluded,
            created_by=created_by or "分析员", finalized=False,
        )
        conn.execute(
            "UPDATE bf_aggregations SET members=?, credential_no=? WHERE id=?",
            (json.dumps(members, ensure_ascii=False), cred["credential_no"], batch_id),
        )
        batch_row = conn.execute("SELECT * FROM bf_aggregations WHERE id=?", (batch_id,)).fetchone()
        result = aggregation_to_dict(batch_row, conn)
    return {"ok": True, "message": f"已创建待补归集 {batch_no}，含 {len(members)} 个关联原采样序号的可用位置；"
                                  "确认时将重新读取接收单可用位置", **result}


def list_aggregations(status: str | None = None) -> list[dict[str, Any]]:
    with database() as conn:
        if status:
            rows = conn.execute(
                "SELECT * FROM bf_aggregations WHERE status=? ORDER BY id DESC LIMIT 500", (status,)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM bf_aggregations ORDER BY id DESC LIMIT 500").fetchall()
        return [aggregation_to_dict(r, conn) for r in rows]


def get_aggregation(batch_ref: Any) -> dict[str, Any]:
    ref = text(batch_ref)
    with database() as conn:
        row = None
        if ref.isdigit():
            row = conn.execute("SELECT * FROM bf_aggregations WHERE id=?", (int(ref),)).fetchone()
        if row is None:
            row = conn.execute("SELECT * FROM bf_aggregations WHERE batch_no=?", (ref,)).fetchone()
        if row is None:
            raise HTTPException(404, f"归集批次不存在：{ref!r}")
        return aggregation_to_dict(row, conn)


def confirm_aggregation(batch_ref: Any, *, confirmed_by: str | None = None) -> dict[str, Any]:
    """归集确认：重新读取接收单的可用位置，冻结成员并出具备注版凭据。"""
    operator = text(confirmed_by) or "分析员"
    now = time.time()
    with database() as conn:
        ref = text(batch_ref)
        batch = None
        if ref.isdigit():
            batch = conn.execute("SELECT * FROM bf_aggregations WHERE id=?", (int(ref),)).fetchone()
        if batch is None:
            batch = conn.execute("SELECT * FROM bf_aggregations WHERE batch_no=?", (ref,)).fetchone()
        if batch is None:
            raise HTTPException(404, f"归集批次不存在：{ref!r}")
        if batch["status"] == AGG_CONFIRMED:
            return {"ok": True, "replayed": True,
                    "message": f"归集批 {batch['batch_no']} 已确认，成员已交付且不可改写",
                    "batch": aggregation_to_dict(batch, conn)}

        receipt = _resolve_receipt_conn(conn, batch["receipt_id"])
        scope_ids = set(_loads_list(batch["scope_position_ids"]))
        pos_rows = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (receipt["id"],)
        ).fetchall()
        positions = [position_to_dict(r, conn) for r in pos_rows]

        # 确认时以接收单「当前可用位置」为准：范围内仍可用的全部纳入；
        # 创建后新确认/补件修复的位置若属于同一接收单且未被他批交付，也按规则读取纳入。
        selected: list[dict[str, Any]] = []
        selected_ids: set[int] = set()
        for p in positions:
            in_scope = (not scope_ids) or (p["id"] in scope_ids)
            if not in_scope:
                continue
            if p["state"] != STATE_AVAILABLE or p["duplicate"] or p["current_reasons"]:
                continue
            ledger = _ledger_get_conn(conn, p["device_id"], p["period"], p["seq"]) if p["effective_key"] else None
            if ledger is not None and ledger["state"] == AGG_CONFIRMED and ledger["aggregation_ref"] \
                    and ledger["aggregation_ref"] != batch["batch_no"]:
                raise HTTPException(409, detail={
                    "message": f"采样序号 {p['seq']} 已交付于 {ledger['aggregation_ref']}，不能重复归集",
                    "code": "already_aggregated",
                })
            m = _member_from_position(p)
            m["receipt_id"] = receipt["id"]
            selected.append(m)
            selected_ids.add(p["id"])

        if not selected:
            raise HTTPException(409, "归集确认时接收单没有可用位置，无法提交归集批")

        excluded = _excluded_snapshot(positions, selected_ids)
        version = batch["version"] or "V1"
        cred = _insert_credential_conn(
            conn, kind="归集确认凭据", target_type="backfill_aggregation",
            target_ref=batch["batch_no"], version=version, receipt=receipt,
            selected=selected, excluded=excluded, created_by=operator, finalized=True,
        )
        member_json = json.dumps(selected, ensure_ascii=False)
        conn.execute(
            "UPDATE bf_aggregations SET status=?, members=?, credential_no=?, confirmed_at=? WHERE id=?",
            (AGG_CONFIRMED, member_json, cred["credential_no"], now, batch["id"]),
        )
        for m in selected:
            p_id = m["position_id"]
            conn.execute(
                "UPDATE bf_positions SET state=?, agg_batch_ref=?, agg_member_id=?, "
                "selected_version=?, selected_credential_no=?, updated_at=? WHERE id=?",
                (STATE_SEALED, batch["batch_no"], m["member_id"], version,
                 cred["credential_no"], now, p_id),
            )
            key = canonical_key(m["device_id"], m["period"], m["seq"])
            conn.execute(
                "INSERT INTO bf_effective_ledger(key,device_id,period,seq,receipt_id,position_id,"
                "reading_ref,state,aggregation_ref,member_id,first_seen_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET "
                "state='已确认', aggregation_ref=excluded.aggregation_ref, member_id=excluded.member_id, "
                "updated_at=excluded.updated_at",
                (key, m["device_id"], m["period"], m["seq"], receipt["id"], p_id,
                 m["reading_ref"], AGG_CONFIRMED, batch["batch_no"], m["member_id"], now, now),
            )
        final_row = conn.execute("SELECT * FROM bf_aggregations WHERE id=?", (batch["id"],)).fetchone()
        batch_dict = aggregation_to_dict(final_row, conn)
    return {"ok": True, "message": f"归集批 {batch_dict['batch_no']} 已提交确认，"
                                   f"{len(selected)} 个有效位置已关联原采样序号并冻结成员",
            "batch": batch_dict, "credential": cred}


def collect_pending(receipt_ref: Any, *, created_by: str | None = None) -> dict[str, Any]:
    """归集批交付后继续补报/新确认的行：另起一笔可办的待补归集，绝不改写已交付成员。"""
    receipt = get_receipt(receipt_ref)
    available = [p for p in receipt["positions"]
                 if p["state"] == STATE_AVAILABLE and not p["duplicate"]
                 and not p["agg_batch_ref"] and not p["selected_batch_id"]]
    if not available:
        return {"ok": False, "message": "接收单没有待归集的新可用位置；已交付批次成员保持不变",
                "batch": None, "receipt_no": receipt["receipt_no"]}
    return create_aggregation(
        receipt_ref, [p["id"] for p in available], created_by=created_by or "分析员",
    )


# ---------------------------------------------------------------------------
# 5) 与既有「归集批次」模块（workbench agg_batch）联动：选版凭据 + 提交落账
# ---------------------------------------------------------------------------

def _resolve_workbench_batch(ref: Any) -> dict[str, Any]:
    ref_text = text(ref)
    rows = store.rows("agg_batch")
    if ref_text.isdigit():
        found = next((r for r in rows if int(r.get("id", -1)) == int(ref_text)), None)
        if found is not None:
            return found
    found = next((r for r in rows if str(r.get("登记编号", "")) == ref_text
                 or str(r.get("batch_no", "")) == ref_text), None)
    if found is None:
        raise HTTPException(404, detail=f"既有归集批次不存在：{ref!r}（可用 id 或登记编号）")
    return found


def select_into_workbench_batch(
    agg_batch_ref: Any,
    receipt_ref: Any,
    position_refs: list[Any] | None = None,
    *,
    operator: str | None = None,
    version: str | None = None,
) -> dict[str, Any]:
    """把接收单的可用位置选入临近提交的既有归集批次，生成能说明「该版选择了它」的凭据。"""
    batch_entry = _resolve_workbench_batch(agg_batch_ref)
    if batch_entry.get("status") == "已确认":
        raise HTTPException(409, detail={
            "message": f"归集批 {batch_entry.get('登记编号') or batch_entry['id']} 已提交交付，"
                       "不能把补交位置写进已交付成员；请对新到行调用 collect-pending 另建待补归集",
            "code": "batch_delivered_immutable",
        })
    if batch_entry.get("status") == "已撤回":
        raise HTTPException(409, detail="归集批次已撤回，不能选入补交位置")

    operator_text = text(operator) or "分析员"
    with database() as conn:
        receipt = _resolve_receipt_conn(conn, receipt_ref)
        if position_refs:
            chosen_rows = [position_to_dict(_resolve_position_conn(conn, receipt["id"], r), conn)
                           for r in position_refs]
        else:
            chosen_rows = [position_to_dict(r, conn) for r in conn.execute(
                "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (receipt["id"],)
            ).fetchall()]
            chosen_rows = [p for p in chosen_rows if p["state"] == STATE_AVAILABLE and not p["duplicate"]]

        for p in chosen_rows:
            if p["state"] != STATE_AVAILABLE or p["duplicate"] or p["current_reasons"]:
                raise HTTPException(409, detail={
                    "message": f"位置 {p['position_no']}（序号 {p['seq']}）不可用或为坏行，不能选入归集批",
                    "code": "position_not_available", "seq": p["seq"],
                    "reasons": p["current_reasons"] or p["reasons"],
                })
            ledger = _ledger_get_conn(conn, p["device_id"], p["period"], p["seq"]) if p["effective_key"] else None
            if ledger is not None and ledger["state"] == AGG_CONFIRMED and ledger["aggregation_ref"]:
                raise HTTPException(409, detail={
                    "message": f"采样序号 {p['seq']} 已在 {ledger['aggregation_ref']} 交付，不能再次选入",
                    "code": "already_aggregated",
                })

        target_ref = str(batch_entry.get("登记编号") or f"agg_batch:{batch_entry['id']}")
        existing_versions = conn.execute(
            "SELECT COUNT(*) AS c FROM bf_credentials WHERE target_type='agg_batch' AND target_ref=?",
            (target_ref,),
        ).fetchone()["c"]
        version_text = text(version) or f"V{existing_versions + 1}"
        members = []
        for p in chosen_rows:
            m = _member_from_position(p)
            m["receipt_id"] = receipt["id"]
            members.append(m)
        all_positions = [position_to_dict(r, conn) for r in conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (receipt["id"],)
        ).fetchall()]
        excluded = _excluded_snapshot(all_positions, {p["id"] for p in chosen_rows})
        cred = _insert_credential_conn(
            conn, kind="归集选版凭据", target_type="agg_batch", target_ref=target_ref,
            version=version_text, receipt=receipt, selected=members, excluded=excluded,
            created_by=operator_text, finalized=False,
        )
        now = time.time()
        for p in chosen_rows:
            conn.execute(
                "UPDATE bf_positions SET selected_version=?, selected_credential_no=?, updated_at=? WHERE id=?",
                (version_text, cred["credential_no"], now, p["id"]),
            )

    # 把选版凭据批注到既有归集批次行，通用资源接口 GET /api/agg_batch/{id} 即可读到。
    with store.edit("agg_batch"):
        live = store.find("agg_batch", int(batch_entry["id"]))
        if live is None:
            raise HTTPException(404, detail=f"归集批次 {batch_entry['id']} 已不存在")
        live.update({
            "backfill_receipt_no": cred["receipt_no"],
            "backfill_credential_no": cred["credential_no"],
            "backfill_selection_version": version_text,
            "backfill_selected_seqs": cred["selected_seqs"],
            "backfill_credential": cred,
            "backfill_members": members,
            "backfill_finalized": False,
        })
    return {
        "ok": True,
        "message": f"归集批 {target_ref} 的版本 {version_text} 已选择接收单 {cred['receipt_no']} 的 "
                   f"{len(members)} 个可用位置（含采样序号 "
                   f"{'、'.join(cred['selected_seqs'])}）；凭据 {cred['credential_no']} 可说明该版选择",
        "credential": cred,
        "agg_batch": store.find("agg_batch", int(batch_entry["id"])),
    }


def finalize_workbench_selection(agg_entry_id: int) -> dict[str, Any] | None:
    """既有归集批次被通用动作确认（生成批次→已确认）时调用：

    重新读取接收单可用位置，冻结选版成员、落台账并出具交付凭据。只写补交库，
    不再次进入 workbench 事务（调用方持有 store.edit 事务，直接把返回批注合并进行记录）。
    """
    entry = store.find("agg_batch", int(agg_entry_id))
    if entry is None:
        return None
    cred_no = entry.get("backfill_credential_no")
    if not cred_no:
        return None
    with database() as conn:
        cred_row = conn.execute(
            "SELECT * FROM bf_credentials WHERE credential_no=?", (cred_no,)
        ).fetchone()
        if cred_row is None:
            return None
        cred = credential_to_dict(cred_row)
        receipt = _resolve_receipt_conn(conn, cred["receipt_id"])
        pos_rows = conn.execute(
            "SELECT * FROM bf_positions WHERE receipt_id=? ORDER BY position_no, id", (receipt["id"],)
        ).fetchall()
        positions = [position_to_dict(r, conn) for r in pos_rows]
        chosen_ids = {item["position_id"] for item in cred["selected"] if isinstance(item, dict)}
        selected: list[dict[str, Any]] = []
        for p in positions:
            if p["id"] not in chosen_ids:
                continue
            if p["state"] != STATE_AVAILABLE or p["duplicate"] or p["current_reasons"]:
                # 选版后该行被退回坏行/重复：不得作为有效输入交付。
                continue
            m = _member_from_position(p)
            m["receipt_id"] = receipt["id"]
            selected.append(m)
        if not selected:
            raise HTTPException(409, detail="归集批确认时，选版凭据中的位置已无可用合格输入")
        excluded = _excluded_snapshot(positions, {m["position_id"] for m in selected})
        final_cred = _insert_credential_conn(
            conn, kind="归集交付凭据", target_type="agg_batch",
            target_ref=cred["target_ref"], version=cred["version"], receipt=receipt,
            selected=selected, excluded=excluded, created_by=entry.get("负责人") or "分析员",
            finalized=True,
        )
        now = time.time()
        target_ref = cred["target_ref"]
        for m in selected:
            conn.execute(
                "UPDATE bf_positions SET state=?, agg_batch_ref=?, agg_member_id=?, "
                "selected_credential_no=?, updated_at=? WHERE id=?",
                (STATE_SEALED, target_ref, m["member_id"], final_cred["credential_no"], now,
                 m["position_id"]),
            )
            key = canonical_key(m["device_id"], m["period"], m["seq"])
            conn.execute(
                "INSERT INTO bf_effective_ledger(key,device_id,period,seq,receipt_id,position_id,"
                "reading_ref,state,aggregation_ref,member_id,first_seen_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET "
                "state='已确认', aggregation_ref=excluded.aggregation_ref, member_id=excluded.member_id, "
                "updated_at=excluded.updated_at",
                (key, m["device_id"], m["period"], m["seq"], receipt["id"], m["position_id"],
                 m["reading_ref"], AGG_CONFIRMED, target_ref, m["member_id"], now, now),
            )
    return {
        "backfill_members": selected,
        "backfill_member_seqs": [m["seq"] for m in selected],
        "backfill_final_credential_no": final_cred["credential_no"],
        "backfill_final_credential": final_cred,
        "backfill_delivered_at": now,
        "backfill_finalized": True,
    }


def submit_workbench_batch(agg_batch_ref: Any, *, operator: str | None = None) -> dict[str, Any]:
    """一站式提交临近的既有归集批：走通用归集动作到「已确认」。

    AggBatchService 的确认钩子会在同一 workbench 事务内调用
    ``finalize_workbench_selection`` 完成补交选版落账与交付凭据，因此这里不再重复落账。
    """
    batch_entry = _resolve_workbench_batch(agg_batch_ref)
    batch_id = int(batch_entry["id"])
    from app.services.agg_batch import AggBatchService

    entry, message = AggBatchService().run_action(batch_id, "生成批次")
    if entry is None:
        raise HTTPException(404, detail=message)
    return {"ok": True, "message": message, "agg_batch": entry}


def list_credentials(target_ref: str | None = None) -> list[dict[str, Any]]:
    with database() as conn:
        if target_ref:
            rows = conn.execute(
                "SELECT * FROM bf_credentials WHERE target_ref=? ORDER BY id DESC LIMIT 500",
                (text(target_ref),),
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM bf_credentials ORDER BY id DESC LIMIT 500").fetchall()
        return [credential_to_dict(r) for r in rows]


def get_credential(credential_no: Any) -> dict[str, Any]:
    ref = text(credential_no)
    with database() as conn:
        row = conn.execute("SELECT * FROM bf_credentials WHERE credential_no=?", (ref,)).fetchone()
        if row is None and ref.isdigit():
            row = conn.execute("SELECT * FROM bf_credentials WHERE id=?", (int(ref),)).fetchone()
        if row is None:
            raise HTTPException(404, f"凭据不存在：{ref!r}")
        return credential_to_dict(row)


def catalog() -> dict[str, Any]:
    return {
        "feature": "离线批量补交办理",
        "说明": "网关离线缓存整组带采样序号的读数，恢复后一次补交；分析员按接收单逐条确认可用位置或要求补件；"
                "归集确认读取接收单可用位置并关联原采样序号；坏行保留原值与原因且不得作为有效输入；"
                "已交付批次成员不可改写，新补报行另起待补归集。",
        "endpoints": [
            {"method": "POST", "path": "/api/offline-backfill/receipts", "用途": "整组补交，生成离线补交接收单"},
            {"method": "GET", "path": "/api/offline-backfill/receipts", "用途": "接收单列表"},
            {"method": "GET", "path": "/api/offline-backfill/receipts/{receipt_ref}", "用途": "接收单详情（含位置）"},
            {"method": "POST", "path": "/api/offline-backfill/receipts/{receipt_ref}/positions/{position_ref}/confirm", "用途": "逐条确认位置可用（坏行拒绝）"},
            {"method": "POST", "path": "/api/offline-backfill/receipts/{receipt_ref}/positions/{position_ref}/supplement-request", "用途": "标记该位置需向原网关补件"},
            {"method": "POST", "path": "/api/offline-backfill/receipts/{receipt_ref}/positions/{position_ref}/supplements", "用途": "原网关补件，只恢复该位置"},
            {"method": "POST", "path": "/api/offline-backfill/supplements", "用途": "按接收单+位置提交补件（平铺入口）"},
            {"method": "GET", "path": "/api/offline-backfill/reconcile", "用途": "按设备/周期/采样序号三元组对账"},
            {"method": "POST", "path": "/api/offline-backfill/original-reports", "用途": "登记原报"},
            {"method": "POST", "path": "/api/offline-backfill/aggregations", "用途": "由可用位置创建一笔待补归集"},
            {"method": "GET", "path": "/api/offline-backfill/aggregations", "用途": "归集批列表"},
            {"method": "POST", "path": "/api/offline-backfill/aggregations/{batch_ref}/confirm", "用途": "归集确认：重读可用位置、冻结成员、出凭据"},
            {"method": "POST", "path": "/api/offline-backfill/receipts/{receipt_ref}/collect", "用途": "为交付后新到可用行另建待补归集"},
            {"method": "POST", "path": "/api/offline-backfill/agg-batches/{agg_batch_ref}/select", "用途": "把接收单可用位置选入临近提交的既有归集批并出版本凭据"},
            {"method": "POST", "path": "/api/offline-backfill/agg-batches/{agg_batch_ref}/submit", "用途": "提交既有归集批并完成选版落账"},
            {"method": "GET", "path": "/api/offline-backfill/credentials", "用途": "选版/交付凭据列表"},
        ],
        "alias_prefixes": list(ALIAS_PREFIXES),
        "scenario_31_32": {
            "缓存时刻": "2026-12-05 12:00",
            "31号": "合格，确认可用后必须被某一归集版本选择（凭据可证），或存在一笔可办的待补归集",
            "32号": "单位缺失的坏行，保留原值与原因，任何情况下不得作为有效输入",
        },
    }


class BackfillService:
    """离线批量补交办理的服务门面：方法与模块级领域函数一一对应。

    既便于 ``from app.offline_backfill import BackfillService`` 的调用方按
    服务对象方式使用，也供 ``app.services.offline_backfill`` 兼容模块转出。
    状态全部持久化在 ``BACKFILL_DB`` 指向的 sqlite 库中，服务对象本身无状态。
    """

    MODULE = "offline_backfill"
    ENTITY = "离线补交接收单"

    # 接收单与位置
    def submit_package(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        return submit_package(payload)

    def list_receipts(self, limit: int = 100) -> list[dict[str, Any]]:
        return list_receipts(limit)

    def get_receipt(self, ref: Any) -> dict[str, Any]:
        return get_receipt(ref)

    def list_positions(self, receipt_ref: Any) -> list[dict[str, Any]]:
        return list_positions(receipt_ref)

    def get_position(self, receipt_ref: Any, position_ref: Any) -> dict[str, Any]:
        return get_position(receipt_ref, position_ref)

    # 逐条确认与补件
    def decide_position(self, receipt_ref, position_ref, decision, *, operator=None, note=None):
        return decide_position(receipt_ref, position_ref, decision, operator=operator, note=note)

    def confirm_position(self, receipt_ref, position_ref, *, operator=None, note=None):
        return confirm_position(receipt_ref, position_ref, operator=operator, note=note)

    def request_supplement(self, receipt_ref, position_ref, *, operator=None, note=None, reason=None):
        return request_supplement(receipt_ref, position_ref, operator=operator, note=note, reason=reason)

    def submit_supplement(self, receipt_ref, position_ref, payload, *, supplement_no=None,
                          gateway_id=None, auto_confirm=False, note=None):
        return submit_supplement(
            receipt_ref, position_ref, payload, supplement_no=supplement_no,
            gateway_id=gateway_id, auto_confirm=auto_confirm, note=note,
        )

    def list_supplements(self, receipt_ref=None):
        return list_supplements(receipt_ref)

    # 对账与原报
    def reconcile(self, device_id, period, seq):
        return reconcile(device_id, period, seq)

    def register_original_report(self, payload):
        return register_original_report(payload)

    def list_original_reports(self):
        return list_original_reports()

    # 归集
    def create_aggregation(self, receipt_ref, position_refs=None, *, batch_no=None,
                           created_by=None, version="V1"):
        return create_aggregation(
            receipt_ref, position_refs, batch_no=batch_no, created_by=created_by, version=version)

    def list_aggregations(self, status=None):
        return list_aggregations(status)

    def get_aggregation(self, batch_ref):
        return get_aggregation(batch_ref)

    def confirm_aggregation(self, batch_ref, *, confirmed_by=None):
        return confirm_aggregation(batch_ref, confirmed_by=confirmed_by)

    def collect_pending(self, receipt_ref, *, created_by=None):
        return collect_pending(receipt_ref, created_by=created_by)

    # 与既有归集批次联动
    def select_into_batch(self, agg_batch_ref, receipt_ref, position_refs=None, *,
                          operator=None, version=None):
        return select_into_workbench_batch(
            agg_batch_ref, receipt_ref, position_refs, operator=operator, version=version)

    def submit_batch(self, agg_batch_ref, *, operator=None):
        return submit_workbench_batch(agg_batch_ref, operator=operator)

    def list_credentials(self, target_ref=None):
        return list_credentials(target_ref)

    def get_credential(self, credential_no):
        return get_credential(credential_no)

    def catalog(self):
        return catalog()


backfill_service = BackfillService()


# ---------------------------------------------------------------------------
# HTTP 路由： canonical 前缀 + 别名前缀，全部注册同一组处理函数
# ---------------------------------------------------------------------------

def _body(payload: dict[str, Any] | None) -> dict[str, Any]:
    return payload if isinstance(payload, dict) else {}


@router.get("", summary="离线批量补交办理入口（接口目录与业务规则）")
def http_root() -> dict[str, Any]:
    return catalog()


@router.get("/catalog", summary="离线批量补交办理接口目录与业务规则")
def get_catalog() -> dict[str, Any]:
    return catalog()


@router.post("/receipts", status_code=201, summary="网关恢复后整组提交离线缓存，生成补交接收单")
def http_submit_receipt(payload: dict[str, Any] = Body(default_factory=dict)) -> Any:
    result = submit_package(_body(payload))
    if result.get("replayed"):
        from fastapi.responses import JSONResponse

        return JSONResponse(status_code=200, content={"ok": True, "replayed": True,
                                                      "message": "相同缓存包编号与内容已提交过，返回原接收单",
                                                      **result})
    return {"ok": True, "message": f"离线补交接收单 {result['receipt_no']} 已收件，"
                                   f"共 {result['summary']['positions']} 个位置，"
                                   f"合格 {result['summary']['合格']}、坏行 {result['summary']['坏行']}",
            **result}


@router.get("/receipts", summary="离线补交接收单列表")
def http_list_receipts(limit: int = 100) -> dict[str, Any]:
    items = list_receipts(limit)
    return {"ok": True, "total": len(items), "items": items}


@router.get("/receipts/{receipt_ref}", summary="离线补交接收单详情（含逐条位置）")
def http_get_receipt(receipt_ref: str) -> dict[str, Any]:
    return {"ok": True, "receipt": get_receipt(receipt_ref)}


@router.get("/receipts/{receipt_ref}/positions/{position_ref}", summary="接收单单个位置详情")
def http_get_position(receipt_ref: str, position_ref: str) -> dict[str, Any]:
    return {"ok": True, "position": get_position(receipt_ref, position_ref)}


@router.post(
    "/receipts/{receipt_ref}/positions/{position_ref}/decision",
    summary="逐条确认位置：decision=confirm 纳入归集 / supplement 向原网关补件",
)
def http_decide(receipt_ref: str, position_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    decision = pick(body, "decision", "决定", "动作", "action", "choice", default=DECISION_ACCEPT)
    return decide_position(
        receipt_ref, position_ref, decision,
        operator=text(pick(body, "operator", "分析员", "确认人", "by", "confirmed_by")) or None,
        note=text(pick(body, "note", "备注", "说明", "reason")) or None,
    )


@router.post("/receipts/{receipt_ref}/positions/{position_ref}/confirm", summary="分析员确认位置可用（坏行返回 409）")
def http_confirm(receipt_ref: str, position_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return confirm_position(
        receipt_ref, position_ref,
        operator=text(pick(body, "operator", "分析员", "确认人", "by")) or None,
        note=text(pick(body, "note", "备注")) or None,
    )


@router.post(
    "/receipts/{receipt_ref}/positions/{position_ref}/supplement-request",
    summary="判定位置需要向原网关补件并生成补件请求单",
)
def http_supplement_request(receipt_ref: str, position_ref: str,
                            payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return request_supplement(
        receipt_ref, position_ref,
        operator=text(pick(body, "operator", "分析员", "确认人", "requested_by")) or None,
        note=text(pick(body, "note", "备注")) or None,
        reason=text(pick(body, "reason", "原因", "补件原因")) or None,
    )


@router.post(
    "/receipts/{receipt_ref}/positions/{position_ref}/supplements",
    summary="原网关对指定位置补件（只恢复该位置，同包报文不改写）",
)
def http_supplement_position(receipt_ref: str, position_ref: str,
                             payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return submit_supplement(
        receipt_ref, position_ref, body,
        supplement_no=text(pick(body, "supplement_no", "补件编号")) or None,
        gateway_id=text(pick(body, "gateway_id", "网关编号")) or None,
        auto_confirm=bool(pick(body, "auto_confirm", "confirm", "自动确认", default=False)),
        note=text(pick(body, "note", "备注")) or None,
    )


@router.post("/supplements", summary="按接收单编号与位置号提交补件（平铺入口）")
def http_supplement_flat(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    receipt_ref = pick(body, "receipt_ref", "receipt_id", "receipt_no", "接收单编号", "receipt")
    position_ref = pick(body, "position_ref", "position_id", "position_no", "position", "位置号", "采样序号", "seq")
    if receipt_ref is None or position_ref is None:
        raise HTTPException(422, detail="补件必须指定 receipt_ref/接收单编号 与 position_ref/位置（位置id、位置号或采样序号）")
    return submit_supplement(
        str(receipt_ref), str(position_ref),
        pick(body, "row", "补件行", "corrected", default=body) if isinstance(
            pick(body, "row", "补件行", "corrected"), Mapping) else body,
        supplement_no=text(pick(body, "supplement_no", "补件编号")) or None,
        gateway_id=text(pick(body, "gateway_id", "网关编号")) or None,
        auto_confirm=bool(pick(body, "auto_confirm", "confirm", "自动确认", default=False)),
        note=text(pick(body, "note", "备注")) or None,
    )


@router.get("/supplements", summary="补件记录列表")
def http_list_supplements(receipt_ref: str | None = None) -> dict[str, Any]:
    items = list_supplements(receipt_ref)
    return {"ok": True, "total": len(items), "items": items}


@router.get("/reconcile", summary="采样序号三元组对账（同设备+同周期）")
def http_reconcile(request: Request) -> dict[str, Any]:
    q = request.query_params
    device = q.get("device_id") or q.get("device") or q.get("设备编号") or ""
    period = q.get("period") or q.get("采集周期") or q.get("周期") or ""
    seq = q.get("seq") or q.get("采样序号") or q.get("sequence") or ""
    return reconcile(device, period, seq)


@router.post("/original-reports", status_code=201, summary="登记原报，供离线补交按三元组对账")
def http_register_original(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return register_original_report(_body(payload))


@router.get("/original-reports", summary="原报列表")
def http_list_originals() -> dict[str, Any]:
    items = list_original_reports()
    return {"ok": True, "total": len(items), "items": items}


@router.post("/aggregations", status_code=201, summary="由接收单可用位置创建一笔待补归集")
def http_create_aggregation(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    receipt_ref = pick(body, "receipt_ref", "receipt_id", "receipt_no", "接收单编号", "receipt")
    if receipt_ref is None:
        raise HTTPException(422, detail="创建待补归集必须指定 receipt_ref/接收单编号")
    refs = pick(body, "position_refs", "positions", "位置", "selected", default=None)
    if isinstance(refs, str):
        refs = [refs]
    result = create_aggregation(
        str(receipt_ref), list(refs) if refs else None,
        batch_no=text(pick(body, "batch_no", "归集批次编号")) or None,
        created_by=text(pick(body, "created_by", "创建人", "负责人")) or None,
        version=text(pick(body, "version", "版本")) or "V1",
    )
    return result


@router.get("/aggregations", summary="离线补交归集批列表")
def http_list_aggregations(status: str | None = None) -> dict[str, Any]:
    items = list_aggregations(status)
    return {"ok": True, "total": len(items), "items": items}


@router.get("/aggregations/{batch_ref}", summary="离线补交归集批详情（含成员与凭据）")
def http_get_aggregation(batch_ref: str) -> dict[str, Any]:
    return {"ok": True, "batch": get_aggregation(batch_ref)}


@router.post("/aggregations/{batch_ref}/confirm", summary="归集确认：重读接收单可用位置并冻结成员")
def http_confirm_aggregation(batch_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return confirm_aggregation(
        batch_ref, confirmed_by=text(pick(body, "confirmed_by", "确认人", "operator")) or None,
    )


@router.post("/receipts/{receipt_ref}/collect", summary="为交付后新到的可用行另建一笔待补归集")
def http_collect(receipt_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return collect_pending(
        receipt_ref, created_by=text(pick(body, "created_by", "创建人", "operator")) or None,
    )


@router.post("/agg-batches/{agg_batch_ref}/select", summary="把接收单可用位置选入临近提交的既有归集批并出版本凭据")
def http_select_workbench(agg_batch_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    receipt_ref = pick(body, "receipt_ref", "receipt_id", "receipt_no", "接收单编号", "receipt")
    if receipt_ref is None:
        raise HTTPException(422, detail="选版必须指定 receipt_ref/接收单编号")
    refs = pick(body, "position_refs", "positions", "位置", "selected", default=None)
    if isinstance(refs, str):
        refs = [refs]
    return select_into_workbench_batch(
        agg_batch_ref, str(receipt_ref), list(refs) if refs else None,
        operator=text(pick(body, "operator", "分析员", "确认人", "负责人")) or None,
        version=text(pick(body, "version", "版本")) or None,
    )


@router.post("/agg-batches/{agg_batch_ref}/submit", summary="提交既有归集批并完成补交选版落账")
def http_submit_workbench(agg_batch_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    body = _body(payload)
    return submit_workbench_batch(
        agg_batch_ref, operator=text(pick(body, "operator", "分析员", "负责人")) or None,
    )


@router.get("/credentials", summary="选版/交付凭据列表")
def http_list_credentials(target_ref: str | None = None) -> dict[str, Any]:
    items = list_credentials(target_ref)
    return {"ok": True, "total": len(items), "items": items}


@router.get("/credentials/{credential_no}", summary="凭据详情：可核验某归集版本选择了哪些采样序号")
def http_get_credential(credential_no: str) -> dict[str, Any]:
    return {"ok": True, "credential": get_credential(credential_no)}


# 别名前缀：/api/backfill 与 /api/offline_backfill 下注册同样的路由，
# 便于按不同命名习惯的收件方/测试直接调用。别名挂在【无前缀】独立路由器上，
# 避免被 canonical 前缀二次拼接；main 中与主路由器一并 include。
alias_router = APIRouter(tags=["离线批量补交(别名)"])


def _register_aliases() -> None:
    alias_index = 0
    for route in list(router.routes):
        path = getattr(route, "path", None)
        methods = getattr(route, "methods", None)
        endpoint = getattr(route, "endpoint", None)
        if not path or not methods or endpoint is None:
            continue
        if not path.startswith(CANONICAL_PREFIX):
            continue
        rel = path[len(CANONICAL_PREFIX):] or ""
        for prefix in ALIAS_PREFIXES:
            alias_index += 1
            alias_router.add_api_route(
                prefix + rel, endpoint, methods=sorted(methods - {"HEAD", "OPTIONS"}),
                status_code=getattr(route, "status_code", 200),
                name=f"bf_alias_{alias_index}_{endpoint.__name__}",
                operation_id=f"bf_alias_{alias_index}_{endpoint.__name__}",
                summary=getattr(route, "summary", None),
            )


_register_aliases()
