"""跨模块聚合API：数据看板、赤潮预警面板、站点地图、数据链路查询、健康指数、异常检测。"""
from __future__ import annotations

from fastapi import APIRouter, Path, Query

from app.store import store
from app.services.cross_module import CrossModule

router = APIRouter(prefix="/api/analysis", tags=["跨模块分析"])


@router.get("/dashboard")
def ocean_dashboard() -> dict:
    """海洋数据总览看板"""
    return CrossModule.ocean_data_overview(store)


@router.get("/station-map")
def station_map(active_only: bool = Query(default=False)) -> dict:
    """站点地图：所有站点及其关联模块数据"""
    result = CrossModule.station_dashboard(store)
    if active_only and "stations" in result:
        result["stations"] = [s for s in result["stations"] if s.get("status") == "运行中"]
        result["total"] = len(result["stations"])
    return result


@router.get("/red-tide-panel")
def red_tide_panel() -> dict:
    """赤潮预警实时面板"""
    return CrossModule.red_tide_panel(store)


@router.get("/chain/station-to-redtide")
def chain_station_redtide(station_name: str = Query(..., description="站点名称")) -> dict:
    """链路1: 站点→水质→营养盐→赤潮预警"""
    return CrossModule.chain_station_to_redtide(store, station_name)


@router.get("/chain/station-to-model")
def chain_station_model(station_name: str = Query(..., description="站点名称")) -> dict:
    """链路2: 站点→海流→海气→模型模拟"""
    return CrossModule.chain_station_to_model(store, station_name)


@router.get("/chain/bio-to-assessment")
def chain_bio_assessment(area: str = Query(..., description="评估区域")) -> dict:
    """链路3: 浮游生物+底栖生物+沉积物→生物多样性→评价报告"""
    return CrossModule.chain_bio_to_assessment(store, area)


@router.get("/chain/pollution-to-assessment")
def chain_pollution_assessment(area: str = Query(..., description="排查区域")) -> dict:
    """链路4: 污染源→水质+营养盐→评价报告（与工作台共用同一份海域材料读取）"""
    with store.snapshot():
        return CrossModule.chain_pollution_to_assessment(store, area)


@router.get("/chain/voyage-to-coop")
def chain_voyage_coop(voyage_number: str = Query(..., description="航次编号")) -> dict:
    """链路5: 调查航次→各调查模块→协作单位"""
    return CrossModule.chain_voyage_to_coop(store, voyage_number)


@router.get("/equipment-status")
def equipment_status() -> dict:
    """链路6: 设备部署→监测模块→数据校准"""
    cal = CrossModule.equipment_calibration_status(store)
    equipment = store.rows("equipment_deploy")
    by_type = {}
    for e in equipment:
        t = e.get("设备类型", "未知")
        by_type[t] = by_type.get(t, 0) + 1
    calibrations = store.rows("data_calibration")
    cal_summary = {}
    for c in calibrations:
        st = c.get("status", "未知")
        cal_summary[st] = cal_summary.get(st, 0) + 1
    return {**cal, "by_type": by_type, "calibration_summary": cal_summary}


@router.get("/habitat-overview")
def habitat_overview() -> dict:
    """链路7: 栖息地制图→各调查数据"""
    return CrossModule.habitat_overview(store)


@router.get("/cross-reference/{module}")
def cross_reference(module: str) -> dict:
    """任意模块的跨模块引用快照"""
    from app.services import service_for
    svc = service_for(module)
    if svc is None:
        return {"module": module, "linked": False, "error": "未知模块"}
    with store.snapshot():
        snap = svc.domain_snapshot()
        cross = svc.cross_module_snapshot() if hasattr(svc, 'cross_module_snapshot') else {}
    return {"module": module, "snapshot": snap, "cross_links": cross}


@router.get("/water-quality-trend/{station}")
def water_quality_trend(station: str = Path(...)) -> dict:
    """水质时间序列趋势分析"""
    rows = [r for r in store.rows("water_quality") if r.get("监测站点") == station]
    by_month = {}
    for r in rows:
        dt = r.get("监测时间", "")
        m = dt[:7] if dt else "未知"
        by_month[m] = by_month.get(m, 0) + 1
    abnormal = len([r for r in rows if r.get("status") == "异常数据"])
    trend = CrossModule.time_series_quality(store, station)
    return {
        "station": station, "total_records": len(rows),
        "abnormal": abnormal, "by_month": by_month,
        "trend_analysis": trend, "recent": rows[:5],
    }


@router.get("/nutrient-enrichment/{area}")
def nutrient_enrichment(area: str = Path(...)) -> dict:
    """营养盐富集化分析"""
    nutrients = [r for r in store.rows("nutrient_monitor") if area in r.get("监测站点", "")]
    warnings = [r for r in nutrients if r.get("status") == "超标预警"]
    quality = [r for r in store.rows("water_quality") if area in r.get("监测站点", "")]
    pollution = [r for r in store.rows("pollution_source") if area in r.get("排查区域", "")]
    vals = CrossModule._extract_nutrient_vals(nutrients)
    ratio = round(vals["nitrate"] / max(vals["phosphate"], 0.01), 1)
    return {
        "area": area, "nutrient_count": len(nutrients),
        "warning_count": len(warnings),
        "avg_nitrate": vals["nitrate"], "avg_phosphate": vals["phosphate"],
        "avg_silicate": vals["silicate"], "avg_ammonia": vals["ammonia"],
        "n_p_ratio": ratio,
        "eutrophication_risk": "高" if ratio > 30 else ("中" if ratio > 16 else "低"),
        "water_quality_count": len(quality),
        "pollution_sources": len(pollution),
    }


@router.get("/biodiversity-hotspot")
def biodiversity_hotspot() -> dict:
    """生物多样性热点区域排名"""
    all_bio = store.rows("biodiversity_index")
    hotspots = []
    for r in all_bio:
        try:
            shannon = float(str(r.get("Shannon指数", "0")))
            simpson = float(str(r.get("Simpson指数", "0")))
            rich = str(r.get("物种丰富度", "0"))
            s_count = int(rich.replace("种", "")) if "种" in rich else int(rich)
        except:
            shannon, simpson, s_count = 0, 0, 0
        area = r.get("评估区域", "")
        plankton = len([p for p in store.rows("plankton_survey") if area in p.get("调查站点", "")])
        benthos = len([b for b in store.rows("benthos_survey") if area in b.get("调查站点", "")])
        hotspots.append({
            "area": area, "shannon": shannon, "simpson": simpson,
            "species_count": s_count, "status": r.get("status", ""),
            "plankton_records": plankton, "benthos_records": benthos,
            "health_score": round(shannon * 20 + simpson * 30 + min(s_count, 50) * 0.5, 1),
        })
    hotspots.sort(key=lambda x: x["health_score"], reverse=True)
    for h in hotspots:
        sc = h["health_score"]
        h["grade"] = "优秀" if sc > 70 else ("良好" if sc > 50 else ("一般" if sc > 30 else "较差"))
    return {"hotspots": hotspots, "total_regions": len(hotspots)}


@router.get("/pollution-risk-map")
def pollution_risk_map() -> dict:
    """污染风险空间分布"""
    with store.snapshot():
        return _pollution_risk_map()


def _pollution_risk_map() -> dict:
    pollution = store.rows("pollution_source")
    areas = {}
    for p in pollution:
        area = p.get("排查区域", "")
        if area not in areas:
            areas[area] = {"confirmed": 0, "pending": 0, "types": [], "quality": 0, "nutrient": 0}
        pt = p.get("污染类型", "")
        areas[area]["types"].append(pt)
        if p.get("status") == "已确认":
            areas[area]["confirmed"] += 1
        else:
            areas[area]["pending"] += 1
        areas[area]["quality"] = len([r for r in store.rows("water_quality") if area in r.get("监测站点", "")])
        areas[area]["nutrient"] = len([r for r in store.rows("nutrient_monitor") if area in r.get("监测站点", "")])
    risk_map = []
    for area, d in areas.items():
        total = d["confirmed"] + d["pending"]
        risk = "高风险" if d["confirmed"] > 0 else ("中等风险" if total > 0 else "低风险")
        risk_map.append({
            "area": area, "pollution_types": list(set(d["types"])),
            "confirmed": d["confirmed"], "pending": d["pending"],
            "quality_records": d["quality"], "nutrient_records": d["nutrient"],
            "risk_level": risk,
        })
    return {"risk_areas": risk_map, "total": len(risk_map)}


@router.get("/voyage-survey-report/{voyage_number}")
def voyage_survey_report(voyage_number: str = Path(...)) -> dict:
    """航次调查汇总"""
    voyage_id = next((r.get("id") for r in store.rows("research_voyage")
                      if r.get("航次编号") == voyage_number), 0)
    voyage = store.find("research_voyage", voyage_id)
    plankton = [r for r in store.rows("plankton_survey") if voyage_number in r.get("备注说明", "")]
    benthos = [r for r in store.rows("benthos_survey") if voyage_number in r.get("备注说明", "")]
    sediment = [r for r in store.rows("sediment_analysis") if voyage_number in r.get("备注说明", "")]
    coop = store.rows("cooperation_unit")
    return {
        "voyage": voyage, "plankton_surveys": len(plankton),
        "benthos_surveys": len(benthos), "sediment_analyses": len(sediment),
        "total_surveys": len(plankton) + len(benthos) + len(sediment),
        "cooperation_units": len(coop),
        "active_cooperation": len([c for c in coop if c.get("status") == "协作中"]),
    }


@router.get("/full-chain-report")
def full_chain_report() -> dict:
    """全部7条数据链路完整报告"""
    stations = CrossModule.stations(store)
    chains = []
    for s in stations:
        name = s.get("站点名称", "")
        chains.append({
            "station": name, "station_status": s.get("status"),
            "quality": CrossModule.chain_station_to_redtide(store, name),
            "hydro": CrossModule.chain_station_to_model(store, name),
        })
    areas = list({s.get("所属海域", "") for s in stations if s.get("所属海域")})
    bio_chains = [CrossModule.chain_bio_to_assessment(store, a) for a in areas]
    poll_chains = [CrossModule.chain_pollution_to_assessment(store, a) for a in areas]
    return {
        "station_chains": chains, "bio_chains": bio_chains,
        "pollution_chains": poll_chains,
        "total_chains": len(chains) + len(bio_chains) + len(poll_chains),
    }


@router.get("/data-quality-score")
def data_quality_score() -> dict:
    """数据质量综合评分"""
    all_modules = store.module_names()
    scores = {}
    for mod in all_modules:
        rows = store.rows(mod)
        complete = len([r for r in rows if not r.get("pending")])
        abnormal = len([r for r in rows if r.get("abnormal")])
        total = len(rows) or 1
        scores[mod] = {
            "total": len(rows), "complete": complete, "abnormal": abnormal,
            "completeness_pct": round(complete / total * 100, 1),
            "quality_pct": round((1 - abnormal / total) * 100, 1),
            "score": round(complete / total * 60 + (1 - abnormal / total) * 40, 1),
        }
    avg = round(sum(s["score"] for s in scores.values()) / max(len(all_modules), 1), 1)
    return {
        "overall_score": avg,
        "grade": "优秀" if avg > 80 else ("良好" if avg > 60 else ("一般" if avg > 40 else "较差")),
        "module_scores": scores,
    }


@router.get("/health-index/{station}")
def health_index(station: str = Path(...)) -> dict:
    """站点综合健康指数"""
    return CrossModule.comprehensive_health_index(store, station)


@router.get("/outlier-detection")
def outlier_detection() -> dict:
    """跨模块异常检测"""
    return CrossModule.outlier_detection(store)


@router.get("/dependency-map")
def dependency_map() -> dict:
    """模块依赖关系映射"""
    return CrossModule.module_interdependence_map(store)


@router.get("/time-series-quality/{station}")
def time_series_quality(station: str = Path(...)) -> dict:
    """水质多指标时间序列"""
    return CrossModule.time_series_quality(store, station)


@router.get("/station-match")
def station_match() -> dict:
    """站点跨模块匹配分析"""
    return CrossModule.station_match_analysis(store)


@router.get("/resource-utilization")
def resource_utilization() -> dict:
    """资源利用效率报告"""
    return CrossModule.resource_utilization_report(store)


@router.get("/temporal-comparison")
def temporal_comparison(period1: str = Query(default="2026-01"), period2: str = Query(default="2026-09")) -> dict:
    """时间对比分析"""
    return CrossModule.temporal_data_comparison(store, period1, period2)


@router.get("/spatial-coverage")
def spatial_coverage() -> dict:
    """空间数据覆盖分析"""
    return CrossModule.spatial_data_coverage(store)


@router.get("/data-quality-checklist")
def data_quality_checklist() -> dict:
    """数据质量检查清单"""
    return CrossModule.data_quality_checklist(store)


@router.get("/seasonal-pattern")
def seasonal_pattern() -> dict:
    """季节性模式分析"""
    return CrossModule.seasonal_pattern_analysis(store)


@router.get("/station-risk-ranking")
def station_risk_ranking() -> dict:
    """站点风险排序"""
    return CrossModule.station_risk_ranking(store)


@router.get("/full-audit")
def full_audit() -> dict:
    """全量跨模块审计"""
    return CrossModule.cross_module_full_audit(store)


@router.get("/monitoring-efficiency")
def monitoring_efficiency() -> dict:
    """监测效率指标"""
    return CrossModule.monitoring_efficiency_metrics(store)


@router.get("/comprehensive-report")
def comprehensive_report() -> dict:
    """综合报告（所有分析维度）"""
    return CrossModule.comprehensive_report(store)


@router.get("/sea-area-comparison")
def sea_area_comparison() -> dict:
    """海域对比分析"""
    return CrossModule.sea_area_comparison(store)


@router.get("/module-timeline")
def module_timeline() -> dict:
    """模块活动时间线"""
    return CrossModule.module_activity_timeline(store)


@router.get("/data-freshness")
def data_freshness() -> dict:
    """数据新鲜度报告"""
    return CrossModule.data_freshness_report(store)


@router.get("/ecosystem-radar")
def ecosystem_radar(station: str = Query(...)) -> dict:
    """生态系统健康雷达图"""
    return CrossModule.ecosystem_health_radar(store, station)


@router.get("/seven-chain-summary")
def seven_chain_summary() -> dict:
    """7条跨模块数据链路摘要"""
    return CrossModule.seven_chain_summary(store)


@router.get("/data-lifecycle-report")
def data_lifecycle_report() -> dict:
    """数据生命周期报告：从采集到分析的完整数据流"""
    modules = store.module_names()
    lifecycle = {}
    stages = {"采集": 0, "验证": 0, "分析": 0, "存储": 0, "报告": 0}
    for mod in modules:
        rows = store.rows(mod)
        for r in rows:
            status = r.get("status", "")
            if any(s in status for s in ["采集", "测量", "调查", "观测"]):
                stages["采集"] += 1
            elif any(s in status for s in ["校验", "校准", "复核", "审定"]):
                stages["验证"] += 1
            elif any(s in status for s in ["分析", "鉴定", "模拟"]):
                stages["分析"] += 1
            elif any(s in status for s in ["上传", "提交", "同步", "归档", "发布"]):
                stages["存储"] += 1
            elif any(s in status for s in ["报告", "评估"]):
                stages["报告"] += 1
        lifecycle[mod] = {
            "total": len(rows),
            "completed": sum(1 for r in rows if not r.get("pending")),
            "pending": sum(1 for r in rows if r.get("pending")),
            "completion_rate": f"{round(sum(1 for r in rows if not r.get('pending')) / max(len(rows), 1) * 100, 1)}%",
        }
    lifecycle["_stages"] = stages
    total_all = sum(stages.values())
    lifecycle["_pipeline_health"] = "通畅" if total_all > 20 else ("部分堵塞" if total_all > 5 else "待建立")
    return {"modules": lifecycle, "total_stages": stages, "total_pipeline_records": total_all}


@router.get("/module-data-density")
def module_data_density() -> dict:
    """模块数据密度：每模块的数据记录密度（按时间窗口）"""
    modules = store.module_names()
    density = {}
    for mod in modules:
        rows = store.rows(mod)
        dates = []
        date_fields = ["监测时间", "调查日期", "发现日期", "观测时间", "分析日期",
                       "校准日期", "建站日期", "更新日期", "模拟日期", "评估日期",
                       "排查日期", "起止日期"]
        for r in rows:
            for f in date_fields:
                dt = str(r.get(f, ""))
                if dt and len(dt) >= 7:
                    dates.append(dt[:7])
                    break
        monthly = {}
        for d in dates:
            monthly[d] = monthly.get(d, 0) + 1
        density[mod] = {
            "total": len(rows), "with_dates": len(dates),
            "months_active": len(monthly),
            "monthly_distribution": monthly,
            "avg_per_month": round(len(dates) / max(len(monthly), 1), 1),
        }
    return {"modules": density, "total_modules": len(modules)}


@router.get("/ecosystem-alert-summary")
def ecosystem_alert_summary() -> dict:
    """生态预警汇总：整合赤潮、污染、异常数据的综合预警"""
    redtide_alerts = CrossModule.red_tide_panel(store)
    outlier = CrossModule.outlier_detection(store)
    risk_ranking = CrossModule.station_risk_ranking(store)
    high_risk = [r for r in risk_ranking["rankings"] if r["risk_level"] in ("极高", "高")]
    active_redtide = redtide_alerts["active_count"]
    total_abnormal = outlier["total_abnormal"]
    alert_level = "红色" if active_redtide > 2 or len(high_risk) > 2 else (
        "橙色" if active_redtide > 0 or len(high_risk) > 0 else (
            "黄色" if total_abnormal > 5 else "绿色"
        )
    )
    return {
        "alert_level": alert_level,
        "timestamp": CrossModule.ocean_data_overview(store)["generated_at"],
        "alerts": {
            "red_tide": f"{active_redtide}个活跃赤潮",
            "high_risk_stations": f"{len(high_risk)}个高风险站点",
            "total_anomalies": f"{total_abnormal}条异常数据",
            "pending_records": f"{outlier['total_pending']}条待处理",
        },
        "high_risk_stations": high_risk,
        "red_tide_details": redtide_alerts["risk_areas"],
        "recommendation": "建议启动应急响应机制" if alert_level in ("红色", "橙色") else (
            "建议加强监测频率" if alert_level == "黄色" else "当前生态系统状态正常"
        ),
    }


@router.get("/station-data-gap-analysis")
def station_data_gap_analysis() -> dict:
    """站点数据缺口分析：找出各站点缺失的数据类型"""
    stations = CrossModule.stations(store)
    gaps = []
    for s in stations:
        name = s.get("站点名称", "")
        q = len(CrossModule.water_quality_by_station(store, name)) > 0
        n = len(CrossModule.nutrients_by_station(store, name)) > 0
        c = len(CrossModule.current_by_station(store, name)) > 0
        m = len(CrossModule.meteo_by_station(store, name)) > 0
        p = len(CrossModule.plankton_by_station(store, name)) > 0
        b = len(CrossModule.benthos_by_station(store, name)) > 0
        sed = len(CrossModule.sediment_by_station(store, name)) > 0
        e = len(CrossModule.equipment_by_station(store, name)) > 0
        missing = []
        if not q: missing.append("水质")
        if not n: missing.append("营养盐")
        if not c: missing.append("海流")
        if not m: missing.append("海气")
        if not p: missing.append("浮游生物")
        if not b: missing.append("底栖生物")
        if not sed: missing.append("沉积物")
        if not e: missing.append("设备")
        gaps.append({
            "station": name, "status": s.get("status"),
            "available_count": 8 - len(missing), "missing_count": len(missing),
            "missing_types": missing,
            "gap_level": "无缺口" if len(missing) == 0 else (
                "轻度" if len(missing) <= 2 else ("中度" if len(missing) <= 4 else "严重")
            ),
        })
    gaps.sort(key=lambda x: x["missing_count"])
    return {"total_stations": len(gaps), "gaps": gaps,
            "stations_with_gaps": sum(1 for g in gaps if g["missing_count"] > 0)}