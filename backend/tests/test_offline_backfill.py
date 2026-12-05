"""离线批量补交办理的契约与业务不变量测试。

覆盖需求中的完整故事线：
- 12:00 离线缓存的 31 号（合格）与 32 号（单位缺失）整组补交生成接收单；
- 逐条确认：坏行 32 任何路径都不能成为有效输入；
- 31 确认可用后，选入临近提交的归集批并产生能说明「该版选择了它」的凭据，
  或形成一笔可办的待补归集；
- 三元组（设备+采集周期+采样序号）对账范围、同 row 重交不累加；
- 坏行原值/原因保留，补件只恢复对应位置且不改写同包报文；
- 归集确认重读接收单可用位置；已交付批次后新补报行另建待补归集。

测试优先直接调用领域函数（与 tests/test_api.py 中 dispatch_feature 的风格一致），
另用 FastAPI TestClient 覆盖 HTTP 路由与别名前缀（缺少 httpx 时自动跳过）。
"""

from __future__ import annotations

import importlib.util
import json
import os
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

# 在导入应用模块前为存储指定隔离的临时位置（每个用例还会再 patch 到独立文件）。
_BOOT_TMP = tempfile.mkdtemp(prefix="bf-boot-")
os.environ.setdefault("BACKFILL_DB", str(Path(_BOOT_TMP) / "backfill.sqlite3"))
os.environ.setdefault("WORKBENCH_DB", str(Path(_BOOT_TMP) / "workbench.sqlite3"))

from fastapi import HTTPException  # noqa: E402

from app import offline_backfill as bf  # noqa: E402
from app.seed import SEED_ROWS  # noqa: E402
from app.services.agg_batch import AggBatchService  # noqa: E402
from app.store import store  # noqa: E402

HAS_HTTPX = importlib.util.find_spec("httpx") is not None


def package_31_32(*, package_no: str = "PKG-GW07-1200", period: str = "P-20261205-12",
                 device: str = "SENS-B07") -> dict:
    """网关 12:00 离线缓存整组：31 号合格、32 号单位缺失。"""
    return {
        "package_no": package_no,
        "gateway_id": "GW-07",
        "cached_at": "2026-12-05 12:00:00",
        "period": period,
        "device_id": device,
        "rows": [
            {
                "采样序号": "31",
                "采集时刻": "2026-12-05 12:05:00",
                "数值": 0.86,
                "单位": "mm",
                "原始报文": {"seq": 31, "device": device, "value": 0.86, "unit": "mm",
                            "raw": "gateway-cache-31"},
            },
            {
                "采样序号": "32",
                "采集时刻": "2026-12-05 12:10:00",
                "数值": 1.12,
                "单位": "",
                "原始报文": {"seq": 32, "device": device, "value": 1.12, "unit": "",
                            "raw": "gateway-cache-32"},
            },
        ],
    }


def reset_workbench(tmp: Path) -> None:
    """把全局 workbench store 重定向到临时库并播种（服务通过同一单例访问）。"""
    store.path = tmp / "workbench.sqlite3"
    store.path.parent.mkdir(parents=True, exist_ok=True)
    with closing(store.connect()) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)")
        db.executemany(
            "INSERT OR IGNORE INTO modules VALUES (?,?)",
            [(name, json.dumps(rows, ensure_ascii=False)) for name, rows in SEED_ROWS.items()],
        )


class BackfillScenarioTest(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_store_path = store.path
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(
            os.environ,
            {"BACKFILL_DB": str(self.tmp / "backfill.sqlite3"),
             "WORKBENCH_DB": str(self.tmp / "workbench.sqlite3")},
        ))
        reset_workbench(self.tmp)

    def tearDown(self) -> None:
        # 还原全局 store 单例路径，避免影响同一进程内后续测试模块。
        store.path = self._orig_store_path

    def _submit(self, **overrides):
        pkg = package_31_32(**overrides)
        return bf.submit_package(pkg), pkg

    def _position(self, receipt, seq):
        return next(p for p in receipt["positions"] if p["seq"] == str(seq))

    # -- 场景主链 ---------------------------------------------------------

    def test_01_receipt_keeps_bad_row_original_value_and_reason(self):
        receipt, _ = self._submit()
        self.assertEqual(receipt["summary"]["positions"], 2)
        p31 = self._position(receipt, 31)
        p32 = self._position(receipt, 32)

        self.assertEqual(p31["quality"], "合格")
        self.assertEqual(p31["state"], bf.STATE_PENDING)
        self.assertEqual(p31["单位"], "mm")

        # 32 号坏行：原值、原单位（缺失）、原始报文与原因全部原样保留。
        self.assertEqual(p32["quality"], "坏行")
        self.assertEqual(p32["reasons"], ["单位缺失"])
        self.assertEqual(p32["坏行原因"], ["单位缺失"])
        self.assertEqual(p32["value"], "1.12")
        self.assertEqual(p32["原值"], "1.12")
        self.assertEqual(p32["unit"], "")
        self.assertIn("gateway-cache-32", json.dumps(p32["原始报文"], ensure_ascii=False))
        self.assertEqual(p32["current_reasons"], ["单位缺失"])

    def test_02_bad_row_32_can_never_become_valid_input(self):
        receipt, _ = self._submit()
        with self.assertRaises(HTTPException) as cm:
            bf.confirm_position(receipt["id"], "32", operator="analyst-lin")
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "bad_row_not_usable")

        # 状态没有被推进，台账里没有 32 的有效读数。
        fresh = bf.get_position(receipt["id"], "32")
        self.assertEqual(fresh["state"], bf.STATE_PENDING)
        rec = bf.reconcile("SENS-B07", "P-20261205-12", "32")
        self.assertFalse(rec["matched"])
        self.assertIsNone(rec["effective_reading"])

    def test_03_good_row_31_confirmed_and_linked_to_original_seq(self):
        receipt, _ = self._submit()
        out = bf.confirm_position(receipt["id"], "31", operator="analyst-lin")
        p31 = out["position"]
        self.assertEqual(p31["state"], bf.STATE_AVAILABLE)
        self.assertTrue(p31["usable_now"])
        self.assertTrue(p31["reading_ref"].startswith("EFF-READ-"))

        rec = bf.reconcile("SENS-B07", "P-20261205-12", "31")
        self.assertTrue(rec["matched"])
        self.assertEqual(rec["effective_reading"]["seq"], "31")
        self.assertEqual(rec["effective_reading"]["device_id"], "SENS-B07")
        self.assertEqual(rec["effective_reading"]["period"], "P-20261205-12")

        # 跨模块落为原始读数，且携带原采样序号关联。
        raw_rows = store.rows("raw_reading")
        landed = [r for r in raw_rows if r.get("采样序号") == "31"
                  and r.get("backfill_receipt_no") == receipt["receipt_no"]]
        self.assertEqual(len(landed), 1)
        self.assertEqual(landed[0]["传感器编号"], "SENS-B07")

        # 重复确认幂等。
        again = bf.confirm_position(receipt["id"], "31")
        self.assertTrue(again.get("replayed"))

    def test_04_credential_proves_version_selected_31_into_near_batch(self):
        """路径 A：临近提交的覆盖时段归集批，选版凭据必须说明该版选择了 31。"""
        batch, missing = AggBatchService().create_entry({
            "覆盖桥段": "B07 桥梁段",
            "时间窗口": "P-20261205-12",
            "采读数": "1",
            "登记编号": "AGG-NEAR-1200",
        })
        self.assertEqual(missing, [])
        receipt, _ = self._submit()
        bf.confirm_position(receipt["id"], "31", operator="analyst-lin")

        selected = bf.select_into_workbench_batch(
            batch["id"], receipt["id"], operator="analyst-lin",
        )
        cred = selected["credential"]
        self.assertEqual(cred["target_type"], "agg_batch")
        self.assertEqual(cred["target_ref"], "AGG-NEAR-1200")
        self.assertEqual(cred["selected_seqs"], ["31"])
        self.assertIn("31", cred["statement"])
        self.assertIn(receipt["receipt_no"], cred["statement"])
        # 凭据显式排除坏行 32 并写明原因。
        excluded_seqs = [e["seq"] for e in cred["excluded"]]
        self.assertIn("32", excluded_seqs)
        self.assertTrue(any("单位缺失" in "、".join(e["reasons"]) for e in cred["excluded"]))

        annotated = store.find("agg_batch", batch["id"])
        self.assertEqual(annotated["backfill_selection_version"], cred["version"])
        self.assertEqual(annotated["backfill_credential_no"], cred["credential_no"])
        self.assertEqual(annotated["backfill_selected_seqs"], ["31"])

        # 经通用归集动作提交批次（等价 POST /api/agg_batch/{id}/actions {"action":"生成批次"}）。
        entry, message = AggBatchService().run_action(batch["id"], "生成批次")
        self.assertEqual(entry["status"], "已确认")
        self.assertTrue(entry["backfill_finalized"])
        self.assertEqual(entry["backfill_member_seqs"], ["31"])
        self.assertTrue(entry["backfill_final_credential_no"])

        # 交付凭据同样可核验该版选择 31，且 32 从未进入成员。
        final_cred = bf.get_credential(entry["backfill_final_credential_no"])
        self.assertEqual(final_cred["selected_seqs"], ["31"])
        self.assertIn("31", final_cred["statement"])
        batch_row = bf.get_position(receipt["id"], "31")
        self.assertEqual(batch_row["state"], bf.STATE_SEALED)
        self.assertEqual(batch_row["agg_batch_ref"], "AGG-NEAR-1200")
        p32 = bf.get_position(receipt["id"], "32")
        self.assertEqual(p32["state"], bf.STATE_PENDING)
        self.assertNotIn("32", entry["backfill_member_seqs"])

        # 重复执行确认不会产生第二份交付凭据。
        AggBatchService().run_action(batch["id"], "生成批次")
        creds = bf.list_credentials("AGG-NEAR-1200")
        self.assertEqual(len(creds), 2)  # 选版凭据 + 交付凭据

        # 已交付批次拒绝再选入新位置（不能悄悄改写已交付成员）。
        with self.assertRaises(HTTPException) as cm:
            bf.select_into_workbench_batch(batch["id"], receipt["id"])
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "batch_delivered_immutable")

    def test_05_or_pending_backfill_aggregation_is_actionable_and_selects_31(self):
        """路径 B：没有挂到临近批次时，存在一笔可办的待补归集且凭据选择 31。"""
        receipt, _ = self._submit()
        bf.confirm_position(receipt["id"], "31", operator="analyst-lin")

        created = bf.create_aggregation(receipt["id"], created_by="analyst-lin")
        batch = created["batch"] if "batch" in created else created
        self.assertEqual(batch["status"], bf.AGG_PENDING)
        self.assertEqual(batch["available_actions"], ["confirm"])
        self.assertEqual([m["seq"] for m in batch["members"]], ["31"])
        self.assertEqual(batch["credential"]["selected_seqs"], ["31"])
        self.assertIn("31", batch["credential"]["statement"])

        confirmed = bf.confirm_aggregation(batch["batch_no"], confirmed_by="analyst-lin")
        final_batch = confirmed["batch"]
        self.assertEqual(final_batch["status"], bf.AGG_CONFIRMED)
        member = final_batch["members"][0]
        self.assertEqual(member["seq"], "31")
        self.assertEqual(member["采样序号"], "31")  # 有效输入关联原采样序号
        self.assertEqual(member["device_id"], "SENS-B07")
        self.assertEqual(member["period"], "P-20261205-12")
        self.assertTrue(member["reading_ref"])
        self.assertEqual(final_batch["credential"]["kind"], "归集确认凭据")
        self.assertEqual(final_batch["credential"]["selected_seqs"], ["31"])

        # 坏行 32 被排除在归集成员与凭据选择之外。
        self.assertNotIn("32", [m["seq"] for m in final_batch["members"]])
        excluded = {e["seq"]: e for e in final_batch["credential"]["excluded"]}
        self.assertIn("32", excluded)
        self.assertIn("单位缺失", excluded["32"]["reasons"])

        # 确认幂等。
        replay = bf.confirm_aggregation(batch["batch_no"])
        self.assertTrue(replay.get("replayed"))

    # -- 对账范围与去重 ---------------------------------------------------

    def test_06_seq_only_reconciles_with_same_device_and_period(self):
        bf.register_original_report({
            "report_no": "ORIG-A-P1-31", "设备编号": "SENS-A", "采集周期": "P1",
            "采样序号": "31", "数值": "1.0", "单位": "mm",
        })
        bf.register_original_report({
            "report_no": "ORIG-B-P1-31", "设备编号": "SENS-B", "采集周期": "P1",
            "采样序号": "31", "数值": "2.0", "单位": "mm",
        })
        bf.register_original_report({
            "report_no": "ORIG-B-P2-31", "设备编号": "SENS-B", "采集周期": "P2",
            "采样序号": "31", "数值": "3.0", "单位": "mm",
        })

        rec_b_p1 = bf.reconcile("SENS-B", "P1", "31")
        self.assertEqual(rec_b_p1["原报"]["report_no"], "ORIG-B-P1-31")
        other = {(r["device_id"], r["period"]) for r in rec_b_p1["same_seq_other_scope"]}
        self.assertIn(("SENS-A", "P1"), other)
        self.assertIn(("SENS-B", "P2"), other)

        rec_a_p2 = bf.reconcile("SENS-A", "P2", "31")
        self.assertFalse(rec_a_p2["matched"])  # 同序号但不同设备/周期，不得对账

    def test_07_package_replay_and_same_row_resubmit_do_not_accumulate(self):
        receipt, pkg = self._submit(package_no="PKG-DEDUP-1")
        bf.confirm_position(receipt["id"], "31")
        agg = bf.create_aggregation(receipt["id"])
        bf.confirm_aggregation(agg["batch_no"])

        # 相同包编号 + 相同内容：返回原接收单。
        replay = bf.submit_package(pkg)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["id"], receipt["id"])
        self.assertEqual(len(bf.get_receipt(receipt["id"])["positions"]), 2)

        # 同一行（同设备/周期/序号 31）换包重交：新位置标记重复，不能确认、不能再归集。
        pkg2 = package_31_32(package_no="PKG-DEDUP-2")
        pkg2["rows"] = [pkg2["rows"][0]] + [{
            "采样序号": "33", "采集时刻": "2026-12-05 12:20:00", "数值": 0.42,
            "单位": "mm", "原始报文": {"seq": 33},
        }]
        receipt2 = bf.submit_package(pkg2)
        dup31 = self._position(receipt2, 31)
        self.assertTrue(dup31["duplicate"])
        self.assertEqual(dup31["state"], bf.STATE_DUPLICATE)
        with self.assertRaises(HTTPException) as cm:
            bf.confirm_position(receipt2["id"], "31")
        self.assertEqual(cm.exception.detail["code"], "duplicate_effective_row")

        # 新行 33 确认后可独立归集；31 不产生第二个成员。
        bf.confirm_position(receipt2["id"], "33")
        batch2 = bf.collect_pending(receipt2["id"])
        self.assertEqual([m["seq"] for m in batch2["members"]], ["33"])
        bf.confirm_aggregation(batch2["batch_no"])

        batch1 = bf.get_aggregation(agg["batch_no"])
        self.assertEqual([m["seq"] for m in batch1["members"]], ["31"])
        ledger31 = bf.reconcile("SENS-B07", "P-20261205-12", "31")
        self.assertEqual(ledger31["effective_reading"]["aggregation_ref"], agg["batch_no"])

    # -- 补件不可变约束 ---------------------------------------------------

    def test_08_supplement_restores_only_target_position(self):
        receipt, _ = self._submit(package_no="PKG-SUP-1")
        p31_before = bf.get_position(receipt["id"], "31")
        p32_before = bf.get_position(receipt["id"], "32")
        self.assertEqual(p32_before["unit"], "")

        req = bf.request_supplement(receipt["id"], "32", operator="analyst-lin",
                                   reason="单位缺失，向 GW-07 补件")
        self.assertEqual(req["position"]["state"], bf.STATE_SUPPLEMENT_REQUESTED)
        self.assertTrue(req["supplement_request"]["request_no"].startswith("BF-SUPR-"))

        result = bf.submit_supplement(receipt["id"], "32", {
            "数值": "1.12",
            "单位": "mm",
            "采集时刻": "2026-12-05 12:10:00",
            "原始报文": {"seq": 32, "device": "SENS-B07", "value": 1.12, "unit": "mm",
                        "raw": "gateway-cache-32-resend"},
            "note": "原网关重发 32 号补件",
        }, gateway_id="GW-07")
        self.assertTrue(result["ok"])
        p32_after = result["position"]

        # 原始值/单位/报文/原因仍为首次收件的坏行记录。
        self.assertEqual(p32_after["value"], "1.12")
        self.assertEqual(p32_after["unit"], "")
        self.assertEqual(p32_after["quality"], "坏行")
        self.assertEqual(p32_after["reasons"], ["单位缺失"])
        self.assertIn("gateway-cache-32\"", json.dumps(p32_after["原始报文"], ensure_ascii=False))
        self.assertNotIn("resend", json.dumps(p32_after["原始报文"], ensure_ascii=False))
        # 当前内容已由补件恢复。
        self.assertEqual(p32_after["current_unit"], "mm")
        self.assertEqual(p32_after["current_quality"], "合格")
        self.assertEqual(p32_after["current_reasons"], [])
        self.assertEqual(p32_after["supplement_count"], 1)
        self.assertEqual(len(p32_after["supplements"]), 1)
        self.assertEqual(p32_after["supplements"][0]["position_id"], p32_after["id"])

        # 同包的 31 号报文与内容完全未被改写。
        p31_after = bf.get_position(receipt["id"], "31")
        self.assertEqual(p31_after["raw_message"], p31_before["raw_message"])
        self.assertEqual(p31_after["value"], p31_before["value"])
        self.assertEqual(p31_after["unit"], p31_before["unit"])
        self.assertEqual(p31_after["supplement_count"], 0)

        # 补件序号/设备/周期不一致必须拒绝，防止把别的位置内容写进来。
        with self.assertRaises(HTTPException) as cm:
            bf.submit_supplement(receipt["id"], "32", {"采样序号": "99", "单位": "mm"})
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "supplement_seq_mismatch")

        # 修复并经分析员再次确认后，32 才能作为有效输入归集。
        bf.confirm_position(receipt["id"], "32", operator="analyst-lin")
        bf.confirm_position(receipt["id"], "31")
        agg = bf.create_aggregation(receipt["id"], ["31", "32"])
        self.assertEqual(sorted(m["seq"] for m in agg["members"]), ["31", "32"])

    # -- 归集确认重读 + 交付后迟到行 --------------------------------------

    def test_09_confirm_reads_receipt_available_positions_freshly(self):
        receipt, _ = self._submit(package_no="PKG-FRESH-1")
        bf.confirm_position(receipt["id"], "31")
        # 默认整单待补归集：创建时只有 31 可用（scope 为空，确认时重读整单）。
        created = bf.create_aggregation(receipt["id"])
        self.assertEqual([m["seq"] for m in created["members"]], ["31"])

        # 批次确认前，32 经补件修复并逐条确认变为可用。
        bf.submit_supplement(receipt["id"], "32", {"数值": "1.12", "单位": "mm"})
        bf.confirm_position(receipt["id"], "32")

        confirmed = bf.confirm_aggregation(created["batch_no"])
        seqs = sorted(m["seq"] for m in confirmed["batch"]["members"])
        self.assertEqual(seqs, ["31", "32"])

    def test_10_late_rows_after_delivery_remain_receivable_in_new_batch(self):
        pkg41 = package_31_32(package_no="PKG-LATE-1")
        pkg41["rows"] = [{
            "采样序号": "41", "采集时刻": "2026-12-05 12:00:00", "数值": "0.1",
            "单位": "mm", "原始报文": {"seq": 41},
        }]
        r1 = bf.submit_package(pkg41)
        bf.confirm_position(r1["id"], "41")
        b1 = bf.create_aggregation(r1["id"])
        bf.confirm_aggregation(b1["batch_no"])
        b1_before = bf.get_aggregation(b1["batch_no"])
        self.assertEqual([m["seq"] for m in b1_before["members"]], ["41"])

        # 批次提交后网关继续补报 42 号：新接收单必须可接收。
        pkg42 = package_31_32(package_no="PKG-LATE-2")
        pkg42["rows"] = [{
            "采样序号": "42", "采集时刻": "2026-12-05 13:00:00", "数值": "0.2",
            "单位": "mm", "原始报文": {"seq": 42},
        }]
        r2 = bf.submit_package(pkg42)
        self.assertEqual(r2["summary"]["positions"], 1)
        bf.confirm_position(r2["id"], "42")

        # 已交付的 B1 成员原样不动。
        b1_after = bf.get_aggregation(b1["batch_no"])
        self.assertEqual(b1_after["status"], bf.AGG_CONFIRMED)
        self.assertEqual([m["seq"] for m in b1_after["members"]], ["41"])
        self.assertTrue(b1_after["confirmed_at"])

        # 新可用行形成一笔可办的待补归集并完成确认。
        pending = bf.collect_pending(r2["id"])
        self.assertEqual([m["seq"] for m in pending["members"]], ["42"])
        bf.confirm_aggregation(pending["batch_no"])
        b2 = bf.get_aggregation(pending["batch_no"])
        self.assertEqual([m["seq"] for m in b2["members"]], ["42"])

        # 没有新可用行时 collect 不再凭空建批。
        empty = bf.collect_pending(r2["id"])
        self.assertFalse(empty["ok"])
        self.assertIsNone(empty["batch"])


@unittest.skipUnless(HAS_HTTPX, "需要 httpx 才能使用 FastAPI TestClient")
class BackfillHttpTest(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_store_path = store.path
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(
            os.environ,
            {"BACKFILL_DB": str(self.tmp / "backfill-http.sqlite3"),
             "WORKBENCH_DB": str(self.tmp / "workbench-http.sqlite3")},
        ))
        reset_workbench(self.tmp)
        from fastapi.testclient import TestClient
        from app.main import app

        self.client = TestClient(app)

    def tearDown(self) -> None:
        store.path = self._orig_store_path

    def test_http_full_scenario_canonical_and_alias(self):
        c = self.client
        # 目录/入口
        catalog = c.get("/api/offline-backfill/catalog")
        self.assertEqual(catalog.status_code, 200)
        self.assertIn("离线批量补交", catalog.json()["feature"])
        self.assertEqual(c.get("/api/offline-backfill").status_code, 200)

        # 临近提交的既有归集批次（走标准 intake 契约）。
        created = c.post("/api/intake/agg_batch", json={
            "覆盖桥段": "B07", "时间窗口": "P-20261205-12", "采读数": "1",
            "登记编号": "AGG-HTTP-1200",
        })
        self.assertEqual(created.status_code, 201, created.text)
        batch_id = created.json()["entry"]["id"]

        # 整组补交（中文键契约）。
        resp = c.post("/api/offline-backfill/receipts", json=package_31_32())
        self.assertEqual(resp.status_code, 201, resp.text)
        receipt = resp.json()
        rid = receipt["id"]

        # 32 坏行确认被 HTTP 409 拒绝。
        bad = c.post(f"/api/offline-backfill/receipts/{rid}/positions/32/confirm",
                     json={"operator": "lin"})
        self.assertEqual(bad.status_code, 409)
        self.assertEqual(bad.json()["detail"]["code"], "bad_row_not_usable")

        # 31 确认可用。
        ok = c.post(f"/api/offline-backfill/receipts/{rid}/positions/31/confirm",
                    json={"operator": "lin"})
        self.assertEqual(ok.status_code, 200, ok.text)
        self.assertEqual(ok.json()["position"]["state"], "可用")

        # 选入临近批次并取得版本凭据。
        sel = c.post(f"/api/offline-backfill/agg-batches/{batch_id}/select",
                     json={"receipt_ref": rid, "operator": "lin"})
        self.assertEqual(sel.status_code, 200, sel.text)
        cred_no = sel.json()["credential"]["credential_no"]
        self.assertEqual(sel.json()["credential"]["selected_seqs"], ["31"])

        # 通用归集动作提交批次（资源路由），钩子完成落账。
        action = c.post(f"/api/agg_batch/{batch_id}/actions", json={"action": "生成批次"})
        self.assertEqual(action.status_code, 200, action.text)
        entry = action.json()["entry"]
        self.assertEqual(entry["status"], "已确认")
        self.assertEqual(entry["backfill_member_seqs"], ["31"])
        self.assertTrue(entry["backfill_finalized"])

        # 凭据接口可核验。
        cred = c.get(f"/api/offline-backfill/credentials/{cred_no}")
        self.assertEqual(cred.status_code, 200)
        self.assertIn("31", cred.json()["credential"]["statement"])

        # 别名前缀 /api/backfill 同样可用（再交一组新包）。
        alias_pkg = package_31_32(package_no="PKG-ALIAS-1")
        alias_pkg["period"] = "P-ALIAS"
        alias_pkg["rows"] = [alias_pkg["rows"][0]]
        ar = c.post("/api/backfill/receipts", json=alias_pkg)
        self.assertEqual(ar.status_code, 201, ar.text)
        self.assertTrue(ar.json()["receipt_no"].startswith("BF-RCP-"))
        self.assertEqual(ar.json()["summary"]["positions"], 1)

        # 另一别名前缀 + 三元组对账查询。
        rec = c.get("/api/offline_backfill/reconcile",
                    params={"device_id": "SENS-B07", "period": "P-20261205-12", "seq": "31"})
        self.assertEqual(rec.status_code, 200)
        self.assertTrue(rec.json()["matched"])

        # OpenAPI 仍可正常生成且包含新接口。
        spec = c.get("/openapi.json")
        self.assertEqual(spec.status_code, 200)
        self.assertIn("/api/offline-backfill/receipts", spec.json()["paths"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
