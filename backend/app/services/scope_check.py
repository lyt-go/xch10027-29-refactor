"""范围核对：排查员打开核对、编辑中断后按核对号恢复、编制人确认当轮材料。

核心约束：
- 材料由 :meth:`CrossModule.pollution_material` 一次读取，整个请求挂在
  ``store.snapshot()`` 上，异常数量、污染确认状态和来源记录同属一轮批次。
- 核对记录先落“处理中”，读完材料再落批次摘要；服务在读完关键数量后中断时，
  核对号仍可查，恢复时能看清原批次是否仍成立。
- 恢复/提交都按核对号回查：原批次没被改写才允许沿用成套原结果；被改写则
  转入“待重新核对”，并写明由谁重建、这次提交能否继续。
"""
from __future__ import annotations

from datetime import datetime

from app.services.cross_module import CrossModule
from app.store import store

STATUS_PENDING = "处理中"
STATUS_READY = "可核对"
STATUS_INTERRUPTED = "已中断"
STATUS_RECHECK = "待重新核对"
STATUS_SUBMITTED = "已提交"

# 哪一类数据变化归谁负责继续核正。
_OWNERS = {
    "abnormal_quality": "水质监测员",
    "pollution_sources": "污染专员",
    "confirmed_sources": "污染专员",
    "nutrient_records": "营养盐监测员",
    "nutrient_warnings": "营养盐监测员",
    "assessment_reports": "编制人",
}


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _summarise_changes(before: dict, after: dict) -> list[dict]:
    changes = []
    for field, label in (
        ("abnormal_quality", "水质异常数"),
        ("pollution_sources", "污染来源记录数"),
        ("confirmed_sources", "污染确认数"),
        ("nutrient_records", "营养盐记录数"),
        ("nutrient_warnings", "营养盐预警数"),
        ("assessment_reports", "评价报告数"),
    ):
        old, new = before.get(field, 0), after.get(field, 0)
        if old != new:
            changes.append({
                "field": field,
                "label": label,
                "before": old,
                "after": new,
                "owner": _OWNERS.get(field, "数据维护人"),
            })
    if before.get("batch") != after.get("batch") and not changes:
        changes.append({
            "field": "batch",
            "label": "来源记录",
            "before": before.get("batch"),
            "after": after.get("batch"),
            "owner": "数据维护人",
        })
    return changes


def _recovery_note(check: dict, changes: list[dict], actor: str) -> dict:
    owners = sorted({c["owner"] for c in changes}) or ["数据维护人"]
    return {
        "status": STATUS_RECHECK,
        "rebuilt_by": actor,
        "rebuilt_at": _now(),
        "responsible": owners,
        "responsible_label": "、".join(owners),
        "can_continue": False,
        "reason": "原核对批次已被改写，不能沿用成套原结果，需重新核对",
        "changes": changes,
        "original_check_id": check.get("check_id"),
        "original_batch": check.get("batch"),
    }


class ScopeCheckService:
    """污染海域范围核对的领域逻辑；路由只做参数校验和响应包装。"""

    # ── 打开核对 ────────────────────────────────────────────

    def open(
        self,
        area: str,
        *,
        inspector: str = "",
        prepared_by: str = "",
        pollution_officer: str = "",
        interrupt_after_read: bool = False,
        interrupt_when_abnormal: int | None = None,
        note: str | None = None,
    ) -> dict:
        area = str(area or "").strip()
        if not area:
            return {"ok": False, "message": "缺少核对海域（area）", "check_id": None}

        checks = store.scope_checks()
        sequence = 1 + max((int(c.get("sequence", 0)) for c in checks), default=0)
        check_id = f"SC-{sequence:04d}"
        while store.scope_check(check_id) is not None:
            sequence += 1
            check_id = f"SC-{sequence:04d}"

        material = CrossModule.pollution_material(store, area, strict=True)
        summary = {
            "abnormal_quality": material["abnormal_quality"],
            "pollution_confirmed": material["pollution_confirmed"],
            "confirmed_sources": material["confirmed_sources"],
            "pollution_sources": material["pollution_sources"],
            "source_records": material["source_records"],
            "nutrient_records": material["nutrient_records"],
            "nutrient_values": material["nutrient_values"],
        }
        record = {
            "check_id": check_id,
            "id": sequence,
            "sequence": sequence,
            "area": area,
            "status": STATUS_READY,
            "round": sequence,
            "inspector": inspector or "排查员",
            "prepared_by": prepared_by,
            "pollution_officer": pollution_officer,
            "created_at": _now(),
            "updated_at": _now(),
            "batch": material["batch"],
            "material": material,
            "summary": summary,
            "attempts": [],
            "recovery": None,
            "submission": None,
            "note": note or "",
        }

        triggered = interrupt_after_read or (
            interrupt_when_abnormal is not None
            and material["abnormal_quality"] == int(interrupt_when_abnormal)
        )
        if triggered:
            # 读出关键数量后让服务回应中断：保留已读到的原批次材料。
            record["status"] = STATUS_INTERRUPTED
            record["recovery"] = {
                "status": STATUS_INTERRUPTED,
                "interrupted_at": _now(),
                "interrupted_by": inspector or "排查员",
                "responsible": ["排查员"],
                "responsible_label": "排查员",
                "can_continue": True,
                "reason": "服务在读出水质异常数后中断，原批次材料已保留，可按核对号恢复",
                "changes": [],
                "rebuilt_by": None,
                "original_check_id": check_id,
                "original_batch": material["batch"],
            }
            record["updated_at"] = _now()
        store.save_scope_check(record)

        result = self._view(record)
        if triggered:
            return {
                "ok": False,
                "interrupted": True,
                "interrupted_at_abnormal": material["abnormal_quality"],
                "check_id": check_id,
                "message": f"核对 {check_id} 在读出水质异常数 {material['abnormal_quality']} 后中断",
                "recovery": record["recovery"],
                "check": result,
            }
        return {
            "ok": True,
            "interrupted": False,
            "interrupted_at_abnormal": None,
            "check_id": check_id,
            "message": f"范围核对 {check_id} 已打开",
            "check": result,
        }

    # ── 按核对号恢复 ────────────────────────────────────────

    def resume(self, check_id: str, *, actor: str = "", note: str | None = None) -> dict:
        check = store.scope_check(check_id)
        if check is None:
            return {"ok": False, "message": f"核对号 {check_id} 不存在", "check": None}

        actor = actor or (check.get("prepared_by") or check.get("inspector") or "编制人")
        live = CrossModule.pollution_material(store, check["area"], strict=True)
        original = check.get("material")

        if not original:
            recovery = {
                "status": STATUS_RECHECK,
                "rebuilt_by": actor,
                "rebuilt_at": _now(),
                "responsible": ["排查员"],
                "responsible_label": "排查员",
                "can_continue": False,
                "reason": "中断发生在材料成套之前，需重新核对",
                "changes": [],
                "original_check_id": check["check_id"],
                "original_batch": check.get("batch"),
            }
            check.update(status=STATUS_RECHECK, recovery=recovery, updated_at=_now())
            check["attempts"].append({"at": _now(), "actor": actor, "action": "恢复", "result": STATUS_RECHECK})
            store.save_scope_check(check)
            return {"ok": False, "check_id": check["check_id"], "status": STATUS_RECHECK,
                    "message": recovery["reason"], "recovery": recovery,
                    "check": self._view(check)}

        if check.get("status") == STATUS_RECHECK:
            # 已经判定原批次失效：即便现场又稳定下来，也不能拿旧批次当可用原结果。
            recovery = check.get("recovery") or _recovery_note(
                check, _summarise_changes(original, live), actor)
            recovery["rebuilt_by"] = actor
            recovery["rebuilt_at"] = _now()
            check["recovery"] = recovery
            check["live_material"] = live
            check["updated_at"] = _now()
            check["attempts"].append({"at": _now(), "actor": actor, "action": "恢复", "result": STATUS_RECHECK})
            store.save_scope_check(check)
            return {"ok": False, "check_id": check["check_id"], "status": STATUS_RECHECK,
                    "message": "原核对批次已失效，须重新核对；恢复责任见 recovery",
                    "recovery": recovery, "check": self._view(check)}

        if live["batch"] == check.get("batch"):
            check.update(status=STATUS_READY, updated_at=_now())
            check["attempts"].append({"at": _now(), "actor": actor, "action": "恢复", "result": "可继续"})
            check["recovery"] = {
                "status": STATUS_READY,
                "rebuilt_by": actor,
                "rebuilt_at": _now(),
                "responsible": [],
                "responsible_label": "",
                "can_continue": True,
                "reason": "原批次未改写，可用成套原结果继续",
                "changes": [],
                "original_check_id": check["check_id"],
                "original_batch": check.get("batch"),
            }
            store.save_scope_check(check)
            return {"ok": True, "check_id": check["check_id"], "status": STATUS_READY,
                    "message": "原批次未改写，可用成套原结果继续",
                    "recovery": check["recovery"], "check": self._view(check)}

        changes = _summarise_changes(original, live)
        recovery = _recovery_note(check, changes, actor)
        if note:
            recovery["note"] = note
        check.update(status=STATUS_RECHECK, recovery=recovery, updated_at=_now(),
                     live_material=live)
        check["attempts"].append({"at": _now(), "actor": actor, "action": "恢复", "result": STATUS_RECHECK})
        store.save_scope_check(check)
        return {
            "ok": False,
            "check_id": check["check_id"],
            "status": STATUS_RECHECK,
            "message": "原核对批次已被改写，需重新核对；恢复责任见 recovery",
            "recovery": recovery,
            "check": self._view(check),
        }

    # ── 编制人确认当轮材料并提交报告 ─────────────────────────

    def submit(
        self,
        check_id: str,
        report_id: int | None = None,
        *,
        prepared_by: str = "",
        note: str | None = None,
    ) -> dict:
        check = store.scope_check(check_id)
        if check is None:
            return {"ok": False, "message": f"核对号 {check_id} 不存在", "check": None}

        actor = prepared_by or check.get("prepared_by") or "编制人"
        live = CrossModule.pollution_material(store, check["area"], strict=True)
        changes = _summarise_changes(check.get("material") or {}, live)

        if check.get("status") == STATUS_SUBMITTED and check.get("batch") == live["batch"]:
            return {"ok": True, "check_id": check["check_id"], "status": STATUS_SUBMITTED,
                    "message": "该核对号的材料已确认并提交", "check": self._view(check)}

        if not check.get("material") or changes or live["batch"] != check.get("batch"):
            recovery = _recovery_note(check, changes or _summarise_changes(check.get("material") or {}, live), actor)
            if note:
                recovery["note"] = note
            check.update(status=STATUS_RECHECK, recovery=recovery, updated_at=_now(),
                         live_material=live)
            check["submission"] = {
                "report_id": report_id,
                "prepared_by": actor,
                "ok": False,
                "at": _now(),
                "message": recovery["reason"],
                "recovery": recovery,
            }
            check["attempts"].append({"at": _now(), "actor": actor, "action": "提交报告", "result": STATUS_RECHECK})
            store.save_scope_check(check)
            return {
                "ok": False,
                "check_id": check["check_id"],
                "status": STATUS_RECHECK,
                "message": "本次提交不能继续：原核对批次已被改写，需重新核对；"
                           f"由{recovery['responsible_label']}负责重建，恢复责任见 recovery",
                "recovery": recovery,
                "entry": None,
                "check": self._view(check),
            }

        # 批次一致：用成套原结果继续，并把评价报告推进到“已提交”。
        submitted_entry = None
        if report_id is not None:
            from app.services import service_for
            report_service = service_for("assessment_report")
            entry, message = report_service.run_action(int(report_id), "提交报告")
            if entry is None:
                check.update(status=STATUS_RECHECK, updated_at=_now())
                store.save_scope_check(check)
                return {"ok": False, "check_id": check["check_id"],
                        "message": message, "check": self._view(check)}
            submitted_entry = entry

        check.update(
            status=STATUS_SUBMITTED,
            updated_at=_now(),
            submission={
                "report_id": report_id,
                "prepared_by": actor,
                "ok": True,
                "at": _now(),
                "message": "批次一致，按成套原结果提交",
                "batch": check.get("batch"),
            },
            recovery={
                "status": STATUS_READY,
                "rebuilt_by": actor,
                "rebuilt_at": _now(),
                "responsible": [],
                "responsible_label": "",
                "can_continue": True,
                "reason": "批次一致，成套原结果可用",
                "changes": [],
                "original_check_id": check["check_id"],
                "original_batch": check.get("batch"),
            },
        )
        check["attempts"].append({"at": _now(), "actor": actor, "action": "提交报告", "result": "已提交"})
        store.save_scope_check(check)
        return {
            "ok": True,
            "check_id": check["check_id"],
            "status": STATUS_SUBMITTED,
            "message": "批次一致，已按成套原结果提交报告",
            "entry": submitted_entry,
            "check": self._view(check),
        }

    # ── 查看 ────────────────────────────────────────────────

    def _view(self, check: dict) -> dict:
        original = check.get("material") or {}
        recovery = check.get("recovery") or {}
        return {
            "check_id": check.get("check_id"),
            "area": check.get("area"),
            "status": check.get("status"),
            "round": check.get("round"),
            "batch": check.get("batch"),
            "inspector": check.get("inspector"),
            "prepared_by": check.get("prepared_by"),
            "pollution_officer": check.get("pollution_officer"),
            "created_at": check.get("created_at"),
            "updated_at": check.get("updated_at"),
            "summary": check.get("summary") or {},
            "source_records": original.get("source_records", {}),
            "abnormal_quality": original.get("abnormal_quality"),
            "pollution_confirmed": original.get("pollution_confirmed"),
            "confirmed_sources": original.get("confirmed_sources"),
            "pollution_sources": original.get("pollution_sources"),
            "pollution_statuses": original.get("pollution_statuses"),
            "nutrient_records": original.get("nutrient_records"),
            "nutrient_values": original.get("nutrient_values"),
            "scope": original.get("scope"),
            "recovery": recovery or None,
            "rebuilt_by": recovery.get("rebuilt_by"),
            "can_continue": recovery.get("can_continue"),
            "responsible": recovery.get("responsible"),
            "responsible_label": recovery.get("responsible_label"),
            "submission": check.get("submission"),
            "attempts": check.get("attempts", []),
            "note": check.get("note"),
            "original": {
                "abnormal_quality": original.get("abnormal_quality"),
                "confirmed_sources": original.get("confirmed_sources"),
                "pollution_confirmed": original.get("pollution_confirmed"),
                "pollution_sources": original.get("pollution_sources"),
                "source_records": original.get("source_records", {}),
                "batch": check.get("batch"),
                "scope": original.get("scope"),
            },
            "live": (check.get("live_material") or {}).get("batch") and {
                "abnormal_quality": check["live_material"].get("abnormal_quality"),
                "confirmed_sources": check["live_material"].get("confirmed_sources"),
                "pollution_confirmed": check["live_material"].get("pollution_confirmed"),
                "pollution_sources": check["live_material"].get("pollution_sources"),
                "batch": check["live_material"].get("batch"),
            },
        }

    def get(self, check_id: str) -> dict | None:
        check = store.scope_check(check_id)
        return self._view(check) if check else None

    def list(self) -> dict:
        checks = [self._view(c) for c in store.scope_checks()]
        return {"items": checks, "total": len(checks)}


scope_check_service = ScopeCheckService()
