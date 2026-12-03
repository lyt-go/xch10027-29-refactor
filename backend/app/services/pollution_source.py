"""污染源排查领域服务：链接水质监测、营养盐监测和评价报告。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.cross_module import CrossModule
from app.store import store


class PollutionSourceService(BaseModuleService):
    MODULE = "pollution_source"
    ENTITY = "排查记录"
    OPERATION_TERM = "开始排查"
    ACTION_HOLD = None
    LIST_FIELDS = ["排查区域", "污染类型", "疑似来源", "污染程度", "排查人员", "排查日期", "排查状态", "备注说明"]
    REQUIRED_FIELDS = ["排查区域", "污染类型", "疑似来源"]
    STATUS_ORDER = ["待排查", "排查中", "已提交", "已确认"]
    ACTION_RULES = {"开始排查": "排查中", "提交结果": "已提交", "确认来源": "已确认"}
    NEGATIVE_ACTIONS = []

    def list_entries(self, *, filters=None, keyword=None, status=None, page=1, size=20):
        items, total = super().list_entries(filters=filters, keyword=keyword, status=status, page=page, size=size)
        for item in items:
            area = item.get("排查区域", "")
            # 工作台和评价链路共用 CrossModule.pollution_material 这一处读取。
            material = CrossModule.pollution_material(store, area)
            item["_link_quality"] = material["water_quality_records"]
            item["_link_nutrient"] = material["nutrient_records"]
            item["_link_assessment"] = material["assessment_reports"]
            item["_pollution_level"] = "严重" if item.get("status") == "已确认" else "排查中"
        return items, total

    def cross_module_snapshot(self) -> dict:
        pollution = store.rows(self.MODULE)
        areas = {r.get("排查区域") for r in pollution}
        return {
            "polluted_areas": len(areas),
            "confirmed_sources": len([r for r in pollution if r.get("status") == "已确认"]),
            "area_details": [CrossModule.chain_pollution_to_assessment(store, a) for a in areas],
        }

    def _on_status_change(self, entry_id: int, action: str, target: str) -> None:
        if target == "已确认":
            entry = store.find(self.MODULE, entry_id)
            if entry:
                area = entry.get("排查区域", "")
                for r in store.rows("assessment_report"):
                    if area in r.get("评价海域", "") and r.get("status") == "编写中":
                        r["主要结论"] = f"发现{entry.get('污染类型','')}污染"
                        r["环境等级"] = "较差"