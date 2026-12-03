"""范围核对接口：污染海域材料同轮读取、核对号恢复与报告提交。

所有读写都包在 ``store.snapshot()`` 里：一次请求内的水质异常数、污染确认
状态和来源记录来自同一轮批次，不会被并发更正读到半新半旧的数据。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, HTTPException, Query

from app.services.cross_module import CrossModule
from app.services.scope_check import scope_check_service
from app.store import store

router = APIRouter(prefix="/api", tags=["范围核对"])


@router.get("/analysis/scope-check")
def list_scope_checks() -> dict:
    """全部核对号及其状态。"""
    with store.snapshot():
        return scope_check_service.list()


@router.get("/analysis/scope-check/{check_id}")
def get_scope_check(check_id: str) -> dict:
    """按核对号回查：谁重建、原批次是否仍成立、这次提交能否继续。"""
    with store.snapshot():
        check = scope_check_service.get(check_id)
    if check is None:
        raise HTTPException(status_code=404, detail=f"核对号 {check_id} 不存在")
    return check


@router.post("/analysis/scope-check")
def open_scope_check(
    area: str = Query(..., description="核对海域（站点名、海域名或 area_a1）"),
    inspector: str = Query(default="", description="排查员"),
    prepared_by: str = Query(default="", description="编制人"),
    pollution_officer: str = Query(default="", description="污染专员"),
    interrupt_after_read: bool = Query(default=False, description="读出关键数量后模拟服务中断"),
    interrupt_when_abnormal: int | None = Query(
        default=None, description="水质异常数读到该值时模拟服务中断（如 2）"),
    note: str | None = Query(default=None),
    payload: dict[str, Any] | None = Body(default=None),
) -> dict:
    """排查员打开范围核对，返回同轮材料。"""
    if payload:
        area = payload.get("area", area)
        inspector = payload.get("inspector", inspector)
        prepared_by = payload.get("prepared_by", prepared_by)
        pollution_officer = payload.get("pollution_officer", pollution_officer)
        note = payload.get("note", note)
        if "interrupt_after_read" in payload:
            interrupt_after_read = bool(payload.get("interrupt_after_read"))
        if payload.get("interrupt_when_abnormal") is not None:
            interrupt_when_abnormal = int(payload["interrupt_when_abnormal"])
    with store.snapshot():
        return scope_check_service.open(
            area,
            inspector=inspector,
            prepared_by=prepared_by,
            pollution_officer=pollution_officer,
            interrupt_after_read=interrupt_after_read,
            interrupt_when_abnormal=interrupt_when_abnormal,
            note=note,
        )


@router.post("/analysis/scope-check/{check_id}/resume")
def resume_scope_check(
    check_id: str,
    actor: str = Query(default=""),
    note: str | None = Query(default=None),
    payload: dict[str, Any] | None = Body(default=None),
) -> dict:
    """断线回来按核对号恢复：原批次仍成立则沿用成套原结果，否则转待重新核对。"""
    if payload:
        actor = payload.get("actor", actor) or payload.get("prepared_by", actor)
        note = payload.get("note", note)
    with store.snapshot():
        return scope_check_service.resume(check_id, actor=actor, note=note)


@router.post("/analysis/scope-check/{check_id}/submit")
def submit_scope_check(
    check_id: str,
    report_id: int | None = Query(default=None),
    prepared_by: str = Query(default=""),
    note: str | None = Query(default=None),
    payload: dict[str, Any] | None = Body(default=None),
) -> dict:
    """编制人用核对号确认当轮材料并实际提交评价报告。"""
    if payload:
        if payload.get("report_id") is not None:
            report_id = int(payload["report_id"])
        prepared_by = payload.get("prepared_by", prepared_by)
        note = payload.get("note", note)
    with store.snapshot():
        return scope_check_service.submit(
            check_id, report_id, prepared_by=prepared_by, note=note)


@router.get("/chain/pollution-to-assessment/scope")
def chain_scope_material(
    area: str = Query(..., description="排查区域"),
    check_id: str | None = Query(default=None),
    strict: bool = Query(default=True),
) -> dict:
    """评价链路入口：给核对号时回放该轮材料，否则实时读同轮严格范围材料。"""
    with store.snapshot():
        if check_id:
            check = scope_check_service.get(check_id)
            if check is None:
                raise HTTPException(status_code=404, detail=f"核对号 {check_id} 不存在")
            return {
                "entry": "assessment_chain",
                "check": check,
                "material": {
                    "abnormal_quality": check.get("abnormal_quality"),
                    "pollution_confirmed": check.get("pollution_confirmed"),
                    "confirmed_sources": check.get("confirmed_sources"),
                    "pollution_sources": check.get("pollution_sources"),
                    "source_records": check.get("source_records") or {},
                    "scope": check.get("scope"),
                    "batch": check.get("batch"),
                },
            }
        material = CrossModule.pollution_material(store, area, strict=strict)
    return {"entry": "assessment_chain", "material": material}
