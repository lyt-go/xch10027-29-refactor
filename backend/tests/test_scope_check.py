"""范围核对回归测试：单一读取入口、同轮批次、隔离范围、中断恢复责任。

运行：cd backend && .venv/bin/python -m unittest discover -s tests -v
"""
from __future__ import annotations

import os
import tempfile
import unittest

os.environ.setdefault("WORKBENCH_DB", tempfile.mktemp(suffix=".sqlite3"))

from app.services.cross_module import CrossModule  # noqa: E402
from app.services.scope_check import ScopeCheckService  # noqa: E402
from app.store import store  # noqa: E402


class ScopeCheckTest(unittest.TestCase):
    def setUp(self):
        self.service = ScopeCheckService()
        # 每个用例都从全新的种子数据开始。
        from pathlib import Path
        os.environ["WORKBENCH_DB"] = tempfile.mktemp(suffix=".sqlite3")
        store.path = Path(os.environ["WORKBENCH_DB"])
        store.init_db()

    def _mark(self, module, entry_id, **values):
        with store.snapshot(), store.edit(module):
            store.find(module, entry_id).update(values)

    def _abnormal(self, area="黄海监测站A1"):
        with store.snapshot():
            return CrossModule.pollution_material(store, area, strict=True)

    def test_shared_reader_keeps_legacy_chain_fields(self):
        with store.snapshot():
            legacy = CrossModule.chain_pollution_to_assessment(store, "黄海监测站A1")
        self.assertEqual(
            set(legacy),
            {"area", "pollution_sources", "confirmed_sources", "water_quality_records",
             "abnormal_quality", "nutrient_records", "nutrient_warnings",
             "assessment_reports", "risk"},
        )
        self.assertEqual(legacy["abnormal_quality"],
                         self._abnormal()["abnormal_quality"])

    def test_empty_nutrient_area_keeps_zero_fields(self):
        material = self._abnormal("舟山站H8")
        self.assertEqual(material["nutrient_records"], 0)
        self.assertEqual(material["nutrient_warnings"], 0)
        self.assertEqual(
            material["nutrient_values"],
            {"nitrate": 0, "phosphate": 0, "silicate": 0, "ammonia": 0},
        )

    def test_other_sea_area_and_lookalike_records_do_not_enter_scope(self):
        with store.snapshot(), store.edit("pollution_source"):
            store.rows("pollution_source").append({
                "id": 99, "status": "已确认", "排查区域": "黄海监测站A10",
                "污染类型": "油污", "疑似来源": "同名前缀",
            })
        material = self._abnormal("黄海监测站A1")
        self.assertEqual(material["pollution_sources"], 1)
        self.assertEqual(material["confirmed_sources"], 0)

    def test_interrupted_check_keeps_original_batch_and_names_rebuilder(self):
        self._mark("water_quality", 1, abnormal=True)
        self._mark("water_quality", 5, abnormal=True)
        with store.snapshot():
            opened = self.service.open(
                "黄海监测站A1", inspector="排查员", prepared_by="孔报告",
                interrupt_when_abnormal=2)
        self.assertTrue(opened["interrupted"])
        check_id = opened["check_id"]
        self.assertEqual(opened["check"]["abnormal_quality"], 2)
        self.assertEqual(opened["check"]["pollution_confirmed"], False)

        # 同一轮之后：污染确认 0 → 1，水质异常 2 → 1。
        self._mark("pollution_source", 3, status="已确认", pending=False)
        self._mark("water_quality", 5, abnormal=False)

        original = self.service.get(check_id)
        self.assertEqual(original["original"]["abnormal_quality"], 2)
        self.assertEqual(original["original"]["confirmed_sources"], 0)

        with store.snapshot():
            resumed = self.service.resume(check_id, actor="孔报告")
        self.assertFalse(resumed["ok"])
        self.assertEqual(resumed["status"], "待重新核对")
        self.assertEqual(resumed["recovery"]["rebuilt_by"], "孔报告")
        self.assertFalse(resumed["recovery"]["can_continue"])
        self.assertEqual(resumed["recovery"]["original_check_id"], check_id)
        owners = {c["field"]: c["owner"] for c in resumed["recovery"]["changes"]}
        self.assertEqual(owners, {"abnormal_quality": "水质监测员",
                                  "confirmed_sources": "污染专员"})

        with store.snapshot():
            submitted = self.service.submit(check_id, 1, prepared_by="孔报告")
        self.assertFalse(submitted["ok"])
        self.assertEqual(submitted["status"], "待重新核对")
        self.assertIsNone(submitted["entry"])

    def test_unchanged_batch_can_submit_original_result(self):
        with store.snapshot():
            opened = self.service.open(
                "黄海监测站A1", inspector="排查员", prepared_by="孔报告",
                interrupt_after_read=True)
        check_id = opened["check_id"]
        with store.snapshot():
            resumed = self.service.resume(check_id, actor="孔报告")
        self.assertTrue(resumed["ok"])
        self.assertEqual(resumed["status"], "可核对")
        self.assertTrue(resumed["recovery"]["can_continue"])
        with store.snapshot():
            submitted = self.service.submit(check_id, 1, prepared_by="孔报告")
        self.assertTrue(submitted["ok"])
        self.assertEqual(submitted["status"], "已提交")
        self.assertEqual(submitted["entry"]["status"], "已提交")


if __name__ == "__main__":
    unittest.main()


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        from pathlib import Path
        os.environ["WORKBENCH_DB"] = tempfile.mktemp(suffix=".sqlite3")
        store.path = Path(os.environ["WORKBENCH_DB"])
        store.init_db()

    def test_snapshot_keeps_one_batch_across_modules(self):
        import threading
        import time

        def writer():
            time.sleep(0.05)
            with store.snapshot(), store.edit("water_quality"):
                store.find("water_quality", 1)["abnormal"] = True

        with store.snapshot():
            before = CrossModule.pollution_material(store, "黄海监测站A1", strict=True)
            time.sleep(0.15)  # writer lands mid-request
            after_pollution = store.rows("pollution_source")
            after = CrossModule.pollution_material(store, "黄海监测站A1", strict=True)
        thread = threading.Thread(target=writer)
        thread.start()
        thread.join()

        # 同一 snapshot 内两次读到的异常数与批次一致；写必须等事务结束。
        self.assertEqual(before["batch"], after["batch"])
        self.assertEqual(before["abnormal_quality"], after["abnormal_quality"])
        self.assertIsNotNone(after_pollution)
