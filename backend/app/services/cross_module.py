"""跨模块数据链路: 领域服务间共享查询与聚合计算。完整支持7条数据链路分析。

污染海域材料只有一处读取入口 (:meth:`CrossModule.pollution_material`)：
污染源工作台和评价链路都从这里取同一轮的水质/污染/营养盐/评价数据，
不要再各自拼一遍查询。
"""
from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
from typing import Any


class CrossModule:
    """跨模块数据访问: 读取store上的任一模块数据, 组装链路聚合视图。"""

    # ── 单模块查询 ──────────────────────────────────────────

    @staticmethod
    def stations(store, *, active_only: bool = False) -> list[dict]:
        rows = store.rows("station_register")
        if active_only:
            rows = [r for r in rows if r.get("status") in ("运行中", "已建站")]
        return rows

    @staticmethod
    def water_quality_by_station(store, station_name: str) -> list[dict]:
        return [r for r in store.rows("water_quality")
                if r.get("监测站点") == station_name]

    @staticmethod
    def nutrients_by_station(store, station_name: str) -> list[dict]:
        return [r for r in store.rows("nutrient_monitor")
                if r.get("监测站点") == station_name]

    @staticmethod
    def red_tide_alerts_by_sea(store, sea_area: str) -> list[dict]:
        return [r for r in store.rows("red_tide_alert")
                if r.get("发生海域") == sea_area]

    @staticmethod
    def plankton_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("plankton_survey")
                if r.get("调查站点") == station]

    @staticmethod
    def benthos_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("benthos_survey")
                if r.get("调查站点") == station]

    @staticmethod
    def sediment_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("sediment_analysis")
                if r.get("采样站点") == station]

    @staticmethod
    def current_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("current_measure")
                if r.get("测量站点") == station]

    @staticmethod
    def meteo_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("meteorological_obs")
                if r.get("观测站点") == station]

    @staticmethod
    def equipment_by_station(store, station: str) -> list[dict]:
        return [r for r in store.rows("equipment_deploy")
                if r.get("部署站点") == station]

    @staticmethod
    def pollution_for_area(store, area: str) -> list[dict]:
        """原海域查法：排查区域与海域名精确匹配（保留给既有调用）。"""
        return [r for r in store.rows("pollution_source")
                if r.get("排查区域") == area]

    # ── 污染海域材料：唯一读取入口 ──────────────────────────

    @staticmethod
    def scope_stations(store, area: str) -> set[str]:
        """把海域名/站点名解析成本轮核对允许的站点集合。

        站点名 → 它所属海域内的全部站点；海域名 → 该海域内的全部站点；
        未登记的名称（如测试用的 area_a1）→ 只认它自己，避免模糊匹配。
        """
        area = str(area or "").strip()
        if not area:
            return {""}
        stations = store.rows("station_register")
        names = {str(s.get("站点名称") or "").strip() for s in stations}
        names.discard("")
        if area in names:
            sea = next((s.get("所属海域") for s in stations
                        if s.get("站点名称") == area), None)
            scoped = {str(s.get("站点名称") or "").strip() for s in stations
                      if s.get("所属海域") == sea}
            scoped.discard("")
            return scoped or {area}
        scoped = {str(s.get("站点名称") or "").strip() for s in stations
                  if s.get("所属海域") == area}
        scoped.discard("")
        return scoped or {area}

    @staticmethod
    def _matches_scope(value, area: str, scoped: set[str] | None, strict: bool,
                       exact: bool = False) -> bool:
        text = str(value or "")
        if not text:
            return False
        if strict:
            return text == area or text in (scoped or set())
        return text == area if exact else area in text

    @staticmethod
    def abnormal_row(row: dict) -> bool:
        """异常口径：显式 abnormal 标记，或状态本身就是异常/预警。"""
        return bool(row.get("abnormal")) or row.get("status") in ("异常数据", "超标预警")

    @staticmethod
    def _batch_digest(modules: dict[str, list[dict]]) -> str:
        payload = []
        for name, rows in sorted(modules.items()):
            payload.append([
                name,
                sorted(
                    (row.get("id"), row.get("status"), CrossModule.abnormal_row(row))
                    for row in rows
                ),
            ])
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()

    @staticmethod
    def pollution_material(store, area: str, *, strict: bool = False) -> dict[str, Any]:
        """污染海域材料：工作台与评价链路共用的唯一读取入口。

        ``strict=False`` 保持原海域查法口径（水质/营养盐/评价按包含匹配，
        污染排查按排查区域精确匹配），供既有链路输出使用。
        ``strict=True`` 供范围核对使用：只认本海域解析出的站点集合，
        另一海域的污染调查、同名但不在本范围的记录都不计入。

        所有模块在同一次调用里读同一个 store 上下文；路由把整个请求放进
        ``store.snapshot()``，因此结果属于同一轮批次。
        """
        area = str(area or "").strip()
        # 同一轮里每个模块只读一次，避免同一请求内两次 SELECT 之间被并发写插入。
        rows_water = store.rows("water_quality")
        rows_pollution = store.rows("pollution_source")
        rows_nutrient = store.rows("nutrient_monitor")
        rows_assessment = store.rows("assessment_report")
        scoped = CrossModule.scope_stations(store, area) if strict else None
        quality = [
            r for r in rows_water
            if CrossModule._matches_scope(r.get("监测站点"), area, scoped, strict)
        ]
        pollution = [
            r for r in rows_pollution
            if CrossModule._matches_scope(
                r.get("排查区域"), area, scoped, strict, exact=not strict)
        ]
        nutrient = [
            r for r in rows_nutrient
            if CrossModule._matches_scope(r.get("监测站点"), area, scoped, strict)
        ]
        assessment = [
            r for r in rows_assessment
            if CrossModule._matches_scope(r.get("评价海域"), area, scoped, strict)
        ]
        confirmed = sum(1 for r in pollution if r.get("status") == "已确认")
        abnormal_quality = sum(1 for r in quality if CrossModule.abnormal_row(r))
        nutrient_warnings = sum(1 for r in nutrient if r.get("status") == "超标预警")
        statuses = {
            status: sum(1 for r in pollution if r.get("status") == status)
            for status in ("待排查", "排查中", "已提交", "已确认")
        }
        material = {
            "area": area,
            "scope": {
                "strict": strict,
                "stations": sorted(scoped) if scoped else ([area] if area else []),
            },
            "pollution_sources": len(pollution),
            "confirmed_sources": confirmed,
            "water_quality_records": len(quality),
            "abnormal_quality": abnormal_quality,
            "nutrient_records": len(nutrient),
            "nutrient_warnings": nutrient_warnings,
            "assessment_reports": len(assessment),
            "risk": "高风险" if confirmed > 0 else ("中等" if pollution else "低风险"),
            "pollution_confirmed": confirmed > 0,
            "pollution_statuses": statuses,
            "nutrient_values": CrossModule._extract_nutrient_vals(nutrient),
            "batch": CrossModule._batch_digest({
                "water_quality": quality,
                "pollution_source": pollution,
                "nutrient_monitor": nutrient,
                "assessment_report": assessment,
            }),
            "source_records": {
                "water_quality": quality,
                "pollution_source": pollution,
                "nutrient_monitor": nutrient,
                "assessment_report": assessment,
            },
        }
        return material

    @staticmethod
    def legacy_material(material: dict[str, Any]) -> dict[str, Any]:
        """链路原有返回字段口径：只投影既有键，保持输出不变。"""
        return {
            key: material[key]
            for key in (
                "area", "pollution_sources", "confirmed_sources",
                "water_quality_records", "abnormal_quality",
                "nutrient_records", "nutrient_warnings",
                "assessment_reports", "risk",
            )
        }

    @staticmethod
    def biodiversity_for_area(store, area: str) -> list[dict]:
        return [r for r in store.rows("biodiversity_index")
                if r.get("评估区域") == area]

    @staticmethod
    def habitat_maps(store, sea_area: str = None) -> list[dict]:
        rows = store.rows("habitat_map")
        if sea_area:
            rows = [r for r in rows if r.get("覆盖海域") == sea_area]
        return rows

    @staticmethod
    def assessments(store, sea_area: str = None) -> list[dict]:
        rows = store.rows("assessment_report")
        if sea_area:
            rows = [r for r in rows if r.get("评价海域") == sea_area]
        return rows

    @staticmethod
    def models_linked_to_station(store, station_name: str) -> list[dict]:
        meteo = CrossModule.meteo_by_station(store, station_name)
        results = []
        for m in meteo:
            theme = m.get("观测站点", station_name)
            models = [r for r in store.rows("model_simulation")
                      if theme in r.get("模拟主题", "")]
            results.extend(models)
        return results

    # ── 主链路1: station → water_quality → nutrient → red_tide_alert ──

    @staticmethod
    def chain_station_to_redtide(store, station_name: str) -> dict:
        quality = CrossModule.water_quality_by_station(store, station_name)
        nutrient = CrossModule.nutrients_by_station(store, station_name)
        area = station_name
        for q in quality:
            area = q.get("监测站点")
            break
        redtide = CrossModule.red_tide_alerts_by_sea(store, area or station_name) if area else []
        n_vals = CrossModule._extract_nutrient_vals(nutrient)
        return {
            "station": station_name, "quality_records": len(quality),
            "nutrient_records": len(nutrient), "red_tide_alerts": len(redtide),
            "risk_level": "高" if len(redtide) > 0 else ("中" if len(nutrient) > 1 else "低"),
            "avg_nitrate": n_vals.get("nitrate", 0),
            "avg_phosphate": n_vals.get("phosphate", 0),
            "quality_detail": quality[:3], "nutrient_detail": nutrient[:3],
            "redtide_detail": redtide[:3],
        }

    @staticmethod
    def _extract_nutrient_vals(nutrient: list[dict]) -> dict:
        result = {"nitrate": 0, "phosphate": 0, "silicate": 0, "ammonia": 0}
        if not nutrient:
            return result
        count = 0
        for n in nutrient:
            try:
                result["nitrate"] += float(str(n.get("硝酸盐浓度", "0")).replace("μmol/L", ""))
                result["phosphate"] += float(str(n.get("磷酸盐浓度", "0")).replace("μmol/L", ""))
                result["silicate"] += float(str(n.get("硅酸盐浓度", "0")).replace("μmol/L", ""))
                result["ammonia"] += float(str(n.get("氨氮浓度", "0")).replace("μmol/L", ""))
                count += 1
            except (ValueError, TypeError):
                pass
        if count > 0:
            for k in result:
                result[k] = round(result[k] / count, 2)
        return result

    # ── 主链路2: station → current_measure → meteorological_obs → model_simulation ──

    @staticmethod
    def chain_station_to_model(store, station_name: str) -> dict:
        current = CrossModule.current_by_station(store, station_name)
        meteo = CrossModule.meteo_by_station(store, station_name)
        models = CrossModule.models_linked_to_station(store, station_name)
        flow_speeds = []
        for c in current:
            try:
                flow_speeds.append(float(str(c.get("流速数据", "0")).replace("m/s", "")))
            except (ValueError, TypeError):
                pass
        wind_speeds = []
        for m in meteo:
            try:
                wind_speeds.append(float(str(m.get("风速读数", "0")).replace("m/s", "")))
            except (ValueError, TypeError):
                pass
        return {
            "station": station_name, "current_records": len(current),
            "meteo_records": len(meteo), "model_records": len(models),
            "avg_flow_speed": round(sum(flow_speeds)/max(len(flow_speeds),1), 2),
            "max_wind_speed": round(max(wind_speeds) if wind_speeds else 0, 1),
            "hydro_status": "已覆盖" if len(current) > 0 and len(meteo) > 0 else "数据不全",
            "model_detail": models[:3],
        }

    # ── 主链路3: plankton + benthos + sediment → biodiversity_index → assessment ──

    @staticmethod
    def chain_bio_to_assessment(store, area: str) -> dict:
        plankton = [r for r in store.rows("plankton_survey") if area in r.get("调查站点", "")]
        benthos = [r for r in store.rows("benthos_survey") if area in r.get("调查站点", "")]
        sediment = [r for r in store.rows("sediment_analysis") if area in r.get("采样站点", "")]
        biodiversity = [r for r in store.rows("biodiversity_index") if area in r.get("评估区域", "")]
        assessment = [r for r in store.rows("assessment_report") if area in r.get("评价海域", "")]
        shannon_vals = []
        for r in biodiversity:
            try:
                shannon_vals.append(float(str(r.get("Shannon指数", "0") or "0")))
            except (ValueError, TypeError):
                pass
        avg_s = round(sum(shannon_vals)/max(len(shannon_vals),1), 2)
        return {
            "area": area, "plankton": len(plankton), "benthos": len(benthos),
            "sediment": len(sediment), "biodiversity": len(biodiversity),
            "assessment": len(assessment), "avg_shannon": avg_s,
            "health": "良好" if avg_s > 2.5 else ("一般" if avg_s > 1.5 else "较差"),
        }

    # ── 主链路4: habitat_map ← 各调查数据 ──

    @staticmethod
    def habitat_overview(store) -> dict:
        maps = store.rows("habitat_map")
        stations = CrossModule.stations(store)
        plankton = store.rows("plankton_survey")
        benthos = store.rows("benthos_survey")
        sediment = store.rows("sediment_analysis")
        substrate_by_area = {}
        vegetation_by_area = {}
        for m in maps:
            area = m.get("覆盖海域", "")
            substrate_by_area[area] = m.get("底质类型", "未知")
            vegetation_by_area[area] = m.get("植被分布", "未知")
        map_details = []
        for m in maps:
            area = m.get("覆盖海域", "")
            map_details.append({
                "name": m.get("图层名称", ""),
                "area": area,
                "substrate": m.get("底质类型", ""),
                "vegetation": m.get("植被分布", ""),
                "terrain": m.get("地形特征", ""),
                "status": m.get("status", ""),
                "plankton": len([r for r in plankton if area in r.get("调查站点", "")]),
                "benthos": len([r for r in benthos if area in r.get("调查站点", "")]),
                "sediment": len([r for r in sediment if area in r.get("采样站点", "")]),
            })
        return {
            "habitat_layers": len(maps), "stations_covered": len(stations),
            "total_survey_records": len(plankton) + len(benthos) + len(sediment),
            "vegetation_types": list(set(vegetation_by_area.values())),
            "substrate_types": list(set(substrate_by_area.values())),
            "layer_details": map_details,
        }

    # ── 主链路5: equipment_deploy → 各监测模块 → data_calibration ──

    @staticmethod
    def equipment_calibration_status(store) -> dict:
        equipment = store.rows("equipment_deploy")
        calibrations = store.rows("data_calibration")
        deployed = [e for e in equipment if e.get("status") in ("已部署", "运行中")]
        cal_by_equipment = {}
        for c in calibrations:
            eid = c.get("仪器编号", "")
            cal_by_equipment.setdefault(eid, []).append(c)
        eq_list = []
        for e in deployed:
            eid = e.get("设备编号", "")
            cal_list = cal_by_equipment.get(eid, [])
            station = e.get("部署站点", "")
            quality = CrossModule.water_quality_by_station(store, station)
            nutrient = CrossModule.nutrients_by_station(store, station)
            eq_list.append({
                "equipment_id": eid, "type": e.get("设备类型", ""),
                "station": station, "status": e.get("status", ""),
                "calibrations": len(cal_list),
                "last_calibration": cal_list[-1].get("校准日期", "无") if cal_list else "无",
                "quality_data": len(quality), "nutrient_data": len(nutrient),
            })
        deployed_ids = {e.get("设备编号") for e in deployed}
        cal_ids = {c.get("仪器编号") for c in calibrations if c.get("status") == "已确认"}
        with_cal = sum(1 for eid in deployed_ids if eid in cal_ids)
        without_cal = len(deployed_ids) - with_cal
        return {
            "total_equipment": len(equipment), "deployed": len(deployed),
            "with_calibration": with_cal, "without_calibration": without_cal,
            "calibration_coverage": f"{round(with_cal / max(len(deployed), 1) * 100, 1)}%",
            "equipment_list": eq_list,
        }

    # ── 主链路6: research_voyage → 各调查模块 → cooperation_unit ──

    @staticmethod
    def chain_voyage_to_coop(store, voyage_number: str) -> dict:
        voyages = [r for r in store.rows("research_voyage")
                   if r.get("航次编号") == voyage_number]
        coop = store.rows("cooperation_unit")
        plankton_s = [r for r in store.rows("plankton_survey") if voyage_number in r.get("备注说明", "")]
        benthos_s = [r for r in store.rows("benthos_survey") if voyage_number in r.get("备注说明", "")]
        sediment_s = [r for r in store.rows("sediment_analysis") if voyage_number in r.get("备注说明", "")]
        surveys = {"plankton": len(plankton_s), "benthos": len(benthos_s), "sediment": len(sediment_s)}
        active_coop = [c for c in coop if c.get("status") == "协作中"]
        return {
            "voyage": voyage_number, "voyage_detail": voyages[:3],
            "cooperation_units": len(coop), "active_coop": len(active_coop),
            "survey_counts": surveys,
            "outcome": "高效" if sum(surveys.values()) > 2 else "进行中",
        }

    # ── 主链路7: pollution_source → 水质/营养盐 → assessment ──

    @staticmethod
    def chain_pollution_to_assessment(store, area: str) -> dict:
        return CrossModule.legacy_material(CrossModule.pollution_material(store, area))

    # ── 综合看板 ────────────────────────────────────────────

    @staticmethod
    def station_dashboard(store) -> dict:
        all_stations = CrossModule.stations(store)
        dashboard = []
        for s in all_stations:
            name = s.get("站点名称", "")
            area = s.get("所属海域", name)
            quality = CrossModule.water_quality_by_station(store, name)
            nutrient = CrossModule.nutrients_by_station(store, name)
            current = CrossModule.current_by_station(store, name)
            meteo = CrossModule.meteo_by_station(store, name)
            equipment = CrossModule.equipment_by_station(store, name)
            plankton = CrossModule.plankton_by_station(store, name)
            benthos = CrossModule.benthos_by_station(store, name)
            sediment = CrossModule.sediment_by_station(store, name)
            redtide = CrossModule.red_tide_alerts_by_sea(store, area)
            data_fields = [bool(quality), bool(nutrient), bool(current), bool(meteo)]
            complete_pct = sum(data_fields) / 4 * 100
            dashboard.append({
                "station_id": s.get("id"), "station_name": name,
                "station_code": s.get("站点编号", ""), "sea_area": area,
                "coords": s.get("经纬坐标", ""), "station_type": s.get("站点类型", ""),
                "status": s.get("status"), "water_quality": len(quality),
                "nutrient": len(nutrient), "current": len(current),
                "meteo": len(meteo), "equipment": len(equipment),
                "plankton": len(plankton), "benthos": len(benthos),
                "sediment": len(sediment), "red_tide_risk": len(redtide) > 0,
                "data_completeness": f"{round(complete_pct)}%",
            })
        return {"stations": dashboard, "total": len(dashboard)}

    @staticmethod
    def red_tide_panel(store) -> dict:
        active_alerts = [r for r in store.rows("red_tide_alert")
                         if r.get("status") in ("已发现", "已上报", "持续中")]
        all_quality = store.rows("water_quality")
        all_nutrient = store.rows("nutrient_monitor")
        risk_areas = []
        for alert in active_alerts:
            area = alert.get("发生海域", "")
            q_count = len([r for r in all_quality if area in r.get("监测站点", "")])
            n_count = len([r for r in all_nutrient if area in r.get("监测站点", "")])
            risk_areas.append({
                "area": area, "species": alert.get("优势藻种", ""),
                "density": alert.get("藻密度", ""), "area_km2": alert.get("影响面积", ""),
                "days": alert.get("持续天数", ""), "quality_records": q_count,
                "nutrient_records": n_count,
                "severity": "严重" if alert.get("status") == "持续中" else "预警",
            })
        return {
            "active_count": len(active_alerts),
            "total_alerts": len(store.rows("red_tide_alert")),
            "risk_areas": risk_areas,
            "overall_risk": "高" if len(active_alerts) > 2 else ("中" if len(active_alerts) > 0 else "低"),
        }

    @staticmethod
    def ocean_data_overview(store) -> dict:
        all_modules = store.module_names()
        total_records = sum(len(store.rows(m)) for m in all_modules)
        active_redtide = len([r for r in store.rows("red_tide_alert")
                              if r.get("status") in ("已发现", "已上报", "持续中")])
        stations_count = len(CrossModule.stations(store))
        active_stations = len([s for s in CrossModule.stations(store)
                               if s.get("status") == "运行中"])
        deployed_equipment = len([e for e in store.rows("equipment_deploy")
                                  if e.get("status") in ("已部署", "运行中")])
        assessment_published = len([a for a in store.rows("assessment_report")
                                    if a.get("status") in ("已审定", "已发布")])
        voyage_active = len([v for v in store.rows("research_voyage")
                             if v.get("status") in ("执行中",)])
        return {
            "system": "海洋环境监测数据分析系统", "version": "2.0.0-enhanced",
            "modules": len(all_modules), "stations": stations_count,
            "active_stations": active_stations, "total_records": total_records,
            "red_tide_active": active_redtide, "deployed_equipment": deployed_equipment,
            "published_assessments": assessment_published, "active_voyages": voyage_active,
            "data_chains": {
                "station_to_redtide": True, "station_to_model": True,
                "bio_to_assessment": True, "pollution_to_assessment": True,
                "voyage_to_coop": True, "equipment_calibration": True,
                "habitat_mapping": True,
            },
            "generated_at": datetime.now().isoformat(),
        }

    # ── 时间序列与趋势分析 ──────────────────────────────────

    @staticmethod
    def time_series_quality(store, station: str, months: int = 3) -> dict:
        """水质时间序列分析：返回指定站点最近N个月的数据变化趋势。"""
        rows = CrossModule.water_quality_by_station(store, station)
        if not rows:
            return {"station": station, "error": "无水质数据"}
        temps, sals, do_vals = [], [], []
        for r in sorted(rows, key=lambda x: str(x.get("监测时间", "0"))):
            try:
                temps.append(float(str(r.get("水温读数", "0")).replace("℃", "")))
                sals.append(float(str(r.get("盐度读数", "0")).replace("psu", "")))
                do_vals.append(float(str(r.get("溶解氧", "0")).replace("mg/L", "")))
            except (ValueError, TypeError):
                pass
        n = len(temps) or 1
        return {
            "station": station,
            "period": f"最近{len(rows)}条记录",
            "avg_temperature": round(sum(temps) / n, 2),
            "avg_salinity": round(sum(sals) / n, 2),
            "avg_dissolved_oxygen": round(sum(do_vals) / n, 2),
            "temp_trend": "上升" if len(temps) > 1 and temps[-1] > temps[0] else ("下降" if len(temps) > 1 else "稳定"),
            "do_trend": "上升" if len(do_vals) > 1 and do_vals[-1] > do_vals[0] else ("下降" if len(do_vals) > 1 else "稳定"),
        }

    @staticmethod
    def comprehensive_health_index(store, station: str) -> dict:
        """综合健康指数：汇总水质、生物、污染等多维指标计算站点健康分数。"""
        quality = CrossModule.water_quality_by_station(store, station)
        nutrient = CrossModule.nutrients_by_station(store, station)
        plankton = CrossModule.plankton_by_station(store, station)
        benthos = CrossModule.benthos_by_station(store, station)
        pollution = CrossModule.pollution_for_area(store, station)
        biodiversity = CrossModule.biodiversity_for_area(store, station)
        # 水质分 (0-30): 正常条数占比
        normal_q = len([q for q in quality if not q.get("abnormal")])
        q_score = round(normal_q / max(len(quality), 1) * 30, 1)
        # 营养盐分 (0-20): 无预警满分
        normal_n = len([n for n in nutrient if n.get("status") != "超标预警"])
        n_score = round(normal_n / max(len(nutrient), 1) * 20, 1)
        # 生物分 (0-25): 调查数据丰富度
        bio_count = len(plankton) + len(benthos)
        b_score = min(25, bio_count * 5)
        # 污染分 (0-25): 无确认来源满分
        confirmed_p = len([p for p in pollution if p.get("status") == "已确认"])
        p_score = max(0, 25 - confirmed_p * 10)
        total = q_score + n_score + b_score + p_score
        return {
            "station": station, "total_score": round(total, 1),
            "grade": "优秀" if total >= 80 else ("良好" if total >= 60 else ("一般" if total >= 40 else "较差")),
            "breakdown": {
                "water_quality": q_score, "nutrient": n_score,
                "biology": b_score, "pollution": p_score,
            },
            "data_records": len(quality) + len(nutrient) + bio_count + len(pollution),
        }

    @staticmethod
    def module_interdependence_map(store) -> dict:
        """生成18个模块之间的依赖关系映射表。"""
        dependencies = {
            "station_register": {
                "provides_to": ["water_quality", "nutrient_monitor", "current_measure",
                                "meteorological_obs", "equipment_deploy", "plankton_survey",
                                "benthos_survey", "sediment_analysis", "habitat_map"],
                "depends_on": [],
                "role": "基础枢纽",
            },
            "water_quality": {
                "provides_to": ["nutrient_monitor", "red_tide_alert", "assessment_report"],
                "depends_on": ["station_register", "equipment_deploy"],
                "role": "观测数据源",
            },
            "nutrient_monitor": {
                "provides_to": ["red_tide_alert", "assessment_report", "biodiversity_index"],
                "depends_on": ["station_register", "water_quality"],
                "role": "化学指标源",
            },
            "red_tide_alert": {
                "provides_to": ["assessment_report"],
                "depends_on": ["water_quality", "nutrient_monitor", "station_register"],
                "role": "预警输出",
            },
            "model_simulation": {
                "provides_to": ["assessment_report", "habitat_map"],
                "depends_on": ["current_measure", "meteorological_obs"],
                "role": "模拟预测",
            },
            "plankton_survey": {
                "provides_to": ["biodiversity_index", "habitat_map"],
                "depends_on": ["station_register", "research_voyage"],
                "role": "生物数据源",
            },
            "benthos_survey": {
                "provides_to": ["biodiversity_index", "habitat_map"],
                "depends_on": ["station_register", "research_voyage"],
                "role": "底栖数据源",
            },
            "sediment_analysis": {
                "provides_to": ["biodiversity_index", "habitat_map"],
                "depends_on": ["station_register", "research_voyage"],
                "role": "地质数据源",
            },
            "biodiversity_index": {
                "provides_to": ["assessment_report"],
                "depends_on": ["plankton_survey", "benthos_survey", "sediment_analysis"],
                "role": "生态评估",
            },
            "assessment_report": {
                "provides_to": [],
                "depends_on": ["biodiversity_index", "pollution_source", "water_quality"],
                "role": "综合输出",
            },
            "pollution_source": {
                "provides_to": ["assessment_report"],
                "depends_on": ["water_quality", "nutrient_monitor"],
                "role": "风险输入",
            },
            "habitat_map": {
                "provides_to": ["assessment_report"],
                "depends_on": ["plankton_survey", "benthos_survey", "sediment_analysis", "station_register"],
                "role": "空间可视化",
            },
            "equipment_deploy": {
                "provides_to": ["water_quality", "data_calibration"],
                "depends_on": ["station_register"],
                "role": "设备保障",
            },
            "data_calibration": {
                "provides_to": ["equipment_deploy"],
                "depends_on": ["equipment_deploy"],
                "role": "精度保障",
            },
            "current_measure": {
                "provides_to": ["model_simulation"],
                "depends_on": ["station_register", "equipment_deploy"],
                "role": "水动力数据",
            },
            "meteorological_obs": {
                "provides_to": ["model_simulation"],
                "depends_on": ["station_register"],
                "role": "气象驱动力",
            },
            "research_voyage": {
                "provides_to": ["plankton_survey", "benthos_survey", "sediment_analysis"],
                "depends_on": ["cooperation_unit"],
                "role": "调查组织",
            },
            "cooperation_unit": {
                "provides_to": ["research_voyage"],
                "depends_on": [],
                "role": "人力保障",
            },
        }
        return {"modules": list(dependencies.keys()), "dependencies": dependencies,
                "total_modules": len(dependencies)}

    @staticmethod
    def outlier_detection(store) -> dict:
        """异常值检测：扫描各模块发现数据异常记录。"""
        results = {}
        all_modules = store.module_names()
        for mod in all_modules:
            rows = store.rows(mod)
            abnormal_s = sum(1 for r in rows if r.get("abnormal"))
            pending_s = sum(1 for r in rows if r.get("pending"))
            results[mod] = {
                "total": len(rows), "abnormal": abnormal_s,
                "pending": pending_s,
                "anomaly_rate": f"{round(abnormal_s / max(len(rows), 1) * 100, 1)}%",
            }
        total_abnormal = sum(r["abnormal"] for r in results.values())
        total_pending = sum(r["pending"] for r in results.values())
        return {
            "total_abnormal": total_abnormal, "total_pending": total_pending,
            "module_details": results,
            "system_status": "正常" if total_abnormal < 5 else ("需关注" if total_abnormal < 10 else "异常较多"),
        }

    @staticmethod
    def station_match_analysis(store) -> dict:
        """站点匹配分析：按站点名称跨模块匹配各服务数据，评估数据完整性。"""
        stations = CrossModule.stations(store)
        match_results = []
        for s in stations:
            name = s.get("站点名称", "")
            match = {"station": name, "status": s.get("status"), "modules": {}}
            quality = CrossModule.water_quality_by_station(store, name)
            nutrient = CrossModule.nutrients_by_station(store, name)
            current = CrossModule.current_by_station(store, name)
            meteo = CrossModule.meteo_by_station(store, name)
            equipment = CrossModule.equipment_by_station(store, name)
            plankton = CrossModule.plankton_by_station(store, name)
            benthos = CrossModule.benthos_by_station(store, name)
            sediment = CrossModule.sediment_by_station(store, name)
            match["modules"] = {
                "water_quality": {"count": len(quality), "status": "已连接" if quality else "未连接"},
                "nutrient_monitor": {"count": len(nutrient), "status": "已连接" if nutrient else "未连接"},
                "current_measure": {"count": len(current), "status": "已连接" if current else "未连接"},
                "meteorological_obs": {"count": len(meteo), "status": "已连接" if meteo else "未连接"},
                "equipment_deploy": {"count": len(equipment), "status": "已连接" if equipment else "未连接"},
                "plankton_survey": {"count": len(plankton), "status": "已连接" if plankton else "未连接"},
                "benthos_survey": {"count": len(benthos), "status": "已连接" if benthos else "未连接"},
                "sediment_analysis": {"count": len(sediment), "status": "已连接" if sediment else "未连接"},
            }
            connected = sum(1 for v in match["modules"].values() if v["count"] > 0)
            match["connectivity"] = f"{connected}/8模块"
            match["complete"] = connected >= 4
            match_results.append(match)
        total_connected = sum(1 for m in match_results if m["complete"])
        avg_connectivity = round(
            sum(len([v for v in m["modules"].values() if v["count"] > 0]) for m in match_results)
            / max(len(match_results), 1), 1
        )
        return {
            "total_stations": len(match_results),
            "fully_connected": total_connected,
            "average_connectivity": avg_connectivity,
            "match_results": match_results,
        }

    @staticmethod
    def resource_utilization_report(store) -> dict:
        """资源利用报告：评估设备、人员、航次等资源的利用效率。"""
        equipment = store.rows("equipment_deploy")
        deployed_count = len([e for e in equipment if e.get("status") in ("已部署", "运行中")])
        producing_data = len([e for e in equipment if e.get("status") == "运行中" and
                              any(len(CrossModule.water_quality_by_station(store, e.get("部署站点", ""))) > 0
                                  for _ in [1])])
        voyages = store.rows("research_voyage")
        active_voyages = len([v for v in voyages if v.get("status") == "执行中"])
        total_surveys = (
            len(store.rows("plankton_survey"))
            + len(store.rows("benthos_survey"))
            + len(store.rows("sediment_analysis"))
        )
        coop = store.rows("cooperation_unit")
        active_coop = len([c for c in coop if c.get("status") == "协作中"])
        assessment = store.rows("assessment_report")
        published = len([a for a in assessment if a.get("status") in ("已审定", "已发布")])
        return {
            "equipment": {"total": len(equipment), "deployed": deployed_count,
                          "producing_data": producing_data,
                          "utilization": f"{round(deployed_count / max(len(equipment), 1) * 100, 1)}%"},
            "voyages": {"total": len(voyages), "active": active_voyages,
                        "surveys_conducted": total_surveys},
            "cooperation": {"total": len(coop), "active": active_coop,
                            "utilization": f"{round(active_coop / max(len(coop), 1) * 100, 1)}%"},
            "outputs": {"assessments_published": published,
                        "data_records": sum(len(store.rows(m)) for m in store.module_names())},
        }

    @staticmethod
    def temporal_data_comparison(store, period1: str = "2026-01", period2: str = "2026-09") -> dict:
        """时间对比分析：比较两个时间段的数据变化趋势。"""
        modules_to_compare = ["water_quality", "nutrient_monitor", "plankton_survey",
                              "benthos_survey", "red_tide_alert", "pollution_source"]
        comparison = {}
        for mod in modules_to_compare:
            rows = store.rows(mod)
            p1 = [r for r in rows if str(r.get("监测时间", r.get("发现日期", r.get("调查日期", r.get("排查日期", ""))))).startswith(period1)]
            p2 = [r for r in rows if str(r.get("监测时间", r.get("发现日期", r.get("调查日期", r.get("排查日期", ""))))).startswith(period2)]
            change = round((len(p2) - len(p1)) / max(len(p1), 1) * 100, 1) if p1 else 100
            comparison[mod] = {
                "period1_count": len(p1), "period2_count": len(p2),
                "change_pct": change,
                "trend": "增加" if change > 10 else ("减少" if change < -10 else "稳定"),
            }
        return {"period1": period1, "period2": period2, "module_comparison": comparison}

    @staticmethod
    def spatial_data_coverage(store) -> dict:
        """空间数据覆盖分析：按海域统计各模块数据分布。"""
        sea_areas = list({s.get("所属海域", "") for s in CrossModule.stations(store)})
        coverage = []
        for area in sea_areas:
            stations = [s for s in CrossModule.stations(store) if s.get("所属海域") == area]
            coverage.append({
                "sea_area": area,
                "stations": len(stations),
                "quality": sum(len(CrossModule.water_quality_by_station(store, s.get("站点名称", "")))
                              for s in stations),
                "nutrient": sum(len(CrossModule.nutrients_by_station(store, s.get("站点名称", "")))
                               for s in stations),
                "current": sum(len(CrossModule.current_by_station(store, s.get("站点名称", "")))
                              for s in stations),
                "meteo": sum(len(CrossModule.meteo_by_station(store, s.get("站点名称", "")))
                            for s in stations),
                "redtide": len(CrossModule.red_tide_alerts_by_sea(store, area)),
                "overall_status": "充分" if any(s.get("status") == "运行中" for s in stations) else "不足",
            })
        return {"sea_areas": len(sea_areas), "coverage": coverage}

    @staticmethod
    def data_quality_checklist(store) -> dict:
        """数据质量检查清单：逐项检查数据完整性、一致性和合理性。"""
        checks = []
        all_quality = store.rows("water_quality")
        temp_values = []
        for q in all_quality:
            try:
                temp_values.append(float(str(q.get("水温读数", "0")).replace("℃", "")))
            except:
                pass
        checks.append({
            "check": "水温数据范围检查", "item": "水温应在-2~35℃之间(海水)",
            "status": "通过" if all(-2 <= t <= 35 for t in temp_values) else "异常",
             "detail": f"检测{len(temp_values)}条记录",
        })
        ph_values = []
        for q in all_quality:
            try:
                ph_values.append(float(str(q.get("pH值", "0"))))
            except:
                pass
        checks.append({
            "check": "pH数据范围检查", "item": "海水pH应在6.5~9.0之间",
            "status": "通过" if all(6.5 <= p <= 9.0 for p in ph_values) else "异常",
            "detail": f"检测{len(ph_values)}条记录",
        })
        all_do_values = []
        for q in all_quality:
            try:
                all_do_values.append(float(str(q.get("溶解氧", "0")).replace("mg/L", "")))
            except:
                pass
        checks.append({
            "check": "溶解氧范围检查", "item": "DO应在0~15mg/L之间",
            "status": "通过" if all(0 <= d <= 15 for d in all_do_values) else "异常",
            "detail": f"检测{len(all_do_values)}条记录",
        })
        salinity_values = []
        for q in all_quality:
            try:
                salinity_values.append(float(str(q.get("盐度读数", "0")).replace("psu", "")))
            except:
                pass
        checks.append({
            "check": "盐度范围检查", "item": "海水盐度应在0~40psu之间",
            "status": "通过" if all(0 <= s <= 40 for s in salinity_values) else "异常",
            "detail": f"检测{len(salinity_values)}条记录",
        })
        # Cross-module consistency
        stations_with_data = 0
        stations_with_issues = 0
        for s in CrossModule.stations(store):
            name = s.get("站点名称", "")
            quality = CrossModule.water_quality_by_station(store, name)
            nutrient = CrossModule.nutrients_by_station(store, name)
            if quality or nutrient:
                stations_with_data += 1
            if bool(quality) != bool(nutrient):
                stations_with_issues += 1
        checks.append({
            "check": "跨模块数据一致性", "item": "同一站点的水质和营养盐数据应同时存在或同时缺失",
            "status": "通过" if stations_with_issues <= 1 else "需关注",
            "detail": f"有数据站点{stations_with_data}个,不一致站点{stations_with_issues}个",
        })
        return {"total_checks": len(checks), "passed": sum(1 for c in checks if c["status"] == "通过"),
                "checks": checks}


    @staticmethod
    def seasonal_pattern_analysis(store) -> dict:
        """季节性模式分析：分析各模块数据在不同季节的分布特征。"""
        seasons = {"冬": [12, 1, 2], "春": [3, 4, 5], "夏": [6, 7, 8], "秋": [9, 10, 11]}
        modules_to_analyze = ["water_quality", "nutrient_monitor", "plankton_survey",
                              "red_tide_alert", "meteorological_obs"]
        pattern = {}
        for mod in modules_to_analyze:
            rows = store.rows(mod)
            seasonal_counts = {s: 0 for s in seasons}
            seasonal_abnormal = {s: 0 for s in seasons}
            date_fields = ["监测时间", "调查日期", "发现日期", "观测时间", "分析日期", "校准日期", "建站日期", "更新日期"]
            for r in rows:
                dt_str = None
                for f in date_fields:
                    if r.get(f):
                        dt_str = str(r.get(f, ""))
                        break
                if dt_str:
                    try:
                        month = int(dt_str.split("-")[1]) if "-" in dt_str else 1
                    except (ValueError, IndexError):
                        month = 1
                    for season, months in seasons.items():
                        if month in months:
                            seasonal_counts[season] += 1
                            if r.get("abnormal"):
                                seasonal_abnormal[season] += 1
                            break
            pattern[mod] = {
                "seasonal_counts": seasonal_counts,
                "seasonal_abnormal": seasonal_abnormal,
                "total": len(rows),
                "peak_season": max(seasonal_counts, key=seasonal_counts.get) if seasonal_counts else "未知",
            }
        return {"seasons": list(seasons.keys()), "module_patterns": pattern,
                "total_modules_analyzed": len(modules_to_analyze)}

    @staticmethod
    def station_risk_ranking(store) -> dict:
        """站点风险排序：根据多维度指标对站点进行风险等级排序。"""
        stations = CrossModule.stations(store)
        rankings = []
        for s in stations:
            name = s.get("站点名称", "")
            area = s.get("所属海域", "")
            quality = CrossModule.water_quality_by_station(store, name)
            nutrient = CrossModule.nutrients_by_station(store, name)
            redtide = CrossModule.red_tide_alerts_by_sea(store, area)
            pollution = CrossModule.pollution_for_area(store, name)
            abnormal_q = sum(1 for q in quality if q.get("abnormal"))
            warning_n = sum(1 for n in nutrient if n.get("status") == "超标预警")
            confirmed_p = sum(1 for p in pollution if p.get("status") == "已确认")
            risk_score = abnormal_q * 10 + warning_n * 15 + confirmed_p * 25 + len(redtide) * 20
            risk_level = "极高" if risk_score > 60 else ("高" if risk_score > 30 else ("中" if risk_score > 10 else "低"))
            rankings.append({
                "station": name, "area": area, "status": s.get("status"),
                "risk_score": risk_score, "risk_level": risk_level,
                "factors": {
                    "abnormal_quality": abnormal_q, "nutrient_warnings": warning_n,
                    "confirmed_pollution": confirmed_p, "red_tide_alerts": len(redtide),
                },
            })
        rankings.sort(key=lambda x: x["risk_score"], reverse=True)
        return {"total_stations": len(rankings), "rankings": rankings,
                "high_risk_count": sum(1 for r in rankings if r["risk_level"] in ("极高", "高"))}

    @staticmethod
    def cross_module_full_audit(store) -> dict:
        """跨模块全量审计：对18个模块的所有数据进行完整性、一致性和质量审计。"""
        audit = {"timestamp": datetime.now().isoformat(), "module_audits": {},
                 "cross_module_checks": [], "overall_status": ""}
        all_modules = store.module_names()
        total_records = 0
        total_issues = 0
        for mod in all_modules:
            rows = store.rows(mod)
            total_records += len(rows)
            issues = []
            if len(rows) == 0:
                issues.append("模块无数据记录")
            abnormal_count = sum(1 for r in rows if r.get("abnormal"))
            if abnormal_count > len(rows) * 0.5 and len(rows) > 0:
                issues.append(f"异常数据占比过高({abnormal_count}/{len(rows)})")
            pending_count = sum(1 for r in rows if r.get("pending"))
            if pending_count == len(rows) and len(rows) > 2:
                issues.append("所有数据处于待处理状态")
            audit["module_audits"][mod] = {
                "total": len(rows), "abnormal": abnormal_count, "pending": pending_count,
                "status": "正常" if not issues else "需关注", "issues": issues,
            }
            total_issues += len(issues)
        stations = CrossModule.stations(store)
        stations_with_data = sum(1 for s in stations if
                                 len(CrossModule.water_quality_by_station(store, s.get("站点名称", ""))) > 0)
        if stations_with_data == 0 and len(stations) > 0:
            audit["cross_module_checks"].append({
                "check": "站点-水质数据关联", "status": "异常",
                "detail": f"{len(stations)}个站点均无水质数据关联"})
        else:
            audit["cross_module_checks"].append({
                "check": "站点-水质数据关联", "status": "正常",
                "detail": f"{stations_with_data}/{len(stations)}站点有水质数据"})
        audit["overall_status"] = "正常" if total_issues < 5 else ("需关注" if total_issues < 15 else "问题较多")
        audit["total_records"] = total_records
        audit["total_issues"] = total_issues
        return audit

    @staticmethod
    def monitoring_efficiency_metrics(store) -> dict:
        """监测效率指标：评估各站点的数据采集效率和覆盖率。"""
        stations = CrossModule.stations(store)
        metrics = []
        for s in stations:
            name = s.get("站点名称", "")
            quality = CrossModule.water_quality_by_station(store, name)
            nutrient = CrossModule.nutrients_by_station(store, name)
            current = CrossModule.current_by_station(store, name)
            meteo = CrossModule.meteo_by_station(store, name)
            plankton = CrossModule.plankton_by_station(store, name)
            benthos = CrossModule.benthos_by_station(store, name)
            sediment = CrossModule.sediment_by_station(store, name)
            total_data = len(quality) + len(nutrient) + len(current) + len(meteo)
            total_bio = len(plankton) + len(benthos) + len(sediment)
            completed = sum(1 for r in quality + nutrient + current + meteo
                           if not r.get("pending"))
            eff = round(completed / max(total_data, 1) * 100, 1)
            metrics.append({
                "station": name, "status": s.get("status"),
                "physical_data": total_data, "biological_data": total_bio,
                "completed_records": completed, "efficiency": f"{eff}%",
                "grade": "高效" if eff > 70 else ("中等" if eff > 40 else "低效"),
            })
        avg_eff = round(sum(
            float(m["efficiency"].replace("%", "")) for m in metrics
        ) / max(len(metrics), 1), 1)
        return {"station_metrics": metrics, "average_efficiency": f"{avg_eff}%",
                "total_stations": len(metrics)}

    @staticmethod
    def comprehensive_report(store) -> dict:
        """综合报告：整合所有分析维度的完整输出报告。"""
        return {
            "dashboard": CrossModule.ocean_data_overview(store),
            "station_map": CrossModule.station_dashboard(store),
            "red_tide": CrossModule.red_tide_panel(store),
            "equipment": CrossModule.equipment_calibration_status(store),
            "habitat": CrossModule.habitat_overview(store),
            "outliers": CrossModule.outlier_detection(store),
            "dependencies": CrossModule.module_interdependence_map(store),
            "risk_ranking": CrossModule.station_risk_ranking(store),
            "seasonal": CrossModule.seasonal_pattern_analysis(store),
            "audit": CrossModule.cross_module_full_audit(store),
            "efficiency": CrossModule.monitoring_efficiency_metrics(store),
            "match_analysis": CrossModule.station_match_analysis(store),
            "resource_util": CrossModule.resource_utilization_report(store),
            "spatial_coverage": CrossModule.spatial_data_coverage(store),
            "quality_checklist": CrossModule.data_quality_checklist(store),
        }

    # ── 海域比较分析 ───────────────────────────────────────

    @staticmethod
    def sea_area_comparison(store) -> dict:
        """海域对比分析：比较不同海域的监测覆盖度、数据质量和生态状况。"""
        sea_areas = list({s.get("所属海域", "") for s in CrossModule.stations(store)})
        comparisons = []
        for area in sea_areas:
            stations = [s for s in CrossModule.stations(store) if s.get("所属海域") == area]
            active = sum(1 for s in stations if s.get("status") == "运行中")
            total_data = 0
            for s in stations:
                name = s.get("站点名称", "")
                total_data += (
                    len(CrossModule.water_quality_by_station(store, name))
                    + len(CrossModule.nutrients_by_station(store, name))
                    + len(CrossModule.current_by_station(store, name))
                    + len(CrossModule.meteo_by_station(store, name))
                    + len(CrossModule.plankton_by_station(store, name))
                    + len(CrossModule.benthos_by_station(store, name))
                    + len(CrossModule.sediment_by_station(store, name))
                )
            red_tide = CrossModule.red_tide_alerts_by_sea(store, area)
            pollution = sum(len(CrossModule.pollution_for_area(store, s.get("站点名称", ""))) for s in stations)
            assessments = sum(len([r for r in store.rows("assessment_report")
                                    if s.get("站点名称") in r.get("评价海域", "")]) for s in stations)
            comparisons.append({
                "sea_area": area,
                "total_stations": len(stations),
                "active_stations": active,
                "total_data_records": total_data,
                "red_tide_alerts": len(red_tide),
                "pollution_sources": pollution,
                "assessment_reports": assessments,
                "coverage_grade": "充分" if total_data > 10 else ("一般" if total_data > 5 else "不足"),
                "risk_grade": "高风险" if len(red_tide) > 0 or pollution > 0 else "低风险",
            })
        comparisons.sort(key=lambda x: x["total_data_records"], reverse=True)
        return {"total_sea_areas": len(sea_areas), "comparisons": comparisons}

    @staticmethod
    def module_activity_timeline(store) -> dict:
        """模块活动时间线：追踪各模块在不同时间的数据活跃度。"""
        months = [f"2026-{m:02d}" for m in range(1, 13)]
        timeline = {}
        for mod in store.module_names():
            rows = store.rows(mod)
            monthly = {m: 0 for m in months}
            date_fields = ["监测时间", "调查日期", "发现日期", "观测时间", "分析日期",
                           "校准日期", "建站日期", "更新日期", "模拟日期", "评估日期",
                           "排查日期", "起止日期"]
            for r in rows:
                for f in date_fields:
                    dt = r.get(f, "")
                    if dt and len(str(dt)) >= 7:
                        month_key = str(dt)[:7]
                        if month_key in monthly:
                            monthly[month_key] += 1
                        break
            timeline[mod] = monthly
        total_by_month = {m: sum(timeline[mod][m] for mod in timeline) for m in months}
        peak_month = max(total_by_month, key=total_by_month.get) if any(total_by_month.values()) else "无数据"
        return {
            "months": months,
            "module_timeline": timeline,
            "total_by_month": total_by_month,
            "peak_month": peak_month,
        }

    @staticmethod
    def data_freshness_report(store) -> dict:
        """数据新鲜度报告：检查各模块最近更新时间和数据时效性。"""
        modules = store.module_names()
        freshness = {}
        for mod in modules:
            rows = store.rows(mod)
            dates = []
            date_fields = ["监测时间", "调查日期", "发现日期", "观测时间", "分析日期",
                           "校准日期", "建站日期", "更新日期", "模拟日期", "评估日期",
                           "排查日期", "起止日期"]
            for r in rows:
                for f in date_fields:
                    dt = r.get(f, "")
                    if dt and len(str(dt)) >= 10:
                        dates.append(str(dt)[:10])
                        break
            if dates:
                dates.sort()
                latest = dates[-1]
                oldest = dates[0]
                days_range = (datetime.strptime(latest, "%Y-%m-%d")
                              - datetime.strptime(oldest, "%Y-%m-%d")).days if oldest else 0
                freshness[mod] = {
                    "total": len(rows),
                    "with_dates": len(dates),
                    "latest": latest,
                    "oldest": oldest,
                    "span_days": days_range,
                    "freshness": "新鲜" if latest and latest >= "2026-09-01" else "较旧",
                }
            else:
                freshness[mod] = {"total": len(rows), "with_dates": 0, "freshness": "无日期信息"}
        fresh_count = sum(1 for v in freshness.values() if v.get("freshness") == "新鲜")
        return {"modules": freshness, "fresh_modules": fresh_count,
                "total_modules": len(modules),
                "freshness_rate": f"{round(fresh_count / max(len(modules), 1) * 100, 1)}%"}

    @staticmethod
    def ecosystem_health_radar(store, station: str) -> dict:
        """生态系统健康雷达图数据：多维度评估生态健康状况。"""
        quality = CrossModule.water_quality_by_station(store, station)
        nutrient = CrossModule.nutrients_by_station(store, station)
        plankton = CrossModule.plankton_by_station(store, station)
        benthos = CrossModule.benthos_by_station(store, station)
        sediment = CrossModule.sediment_by_station(store, station)
        biodiversity = CrossModule.biodiversity_for_area(store, station)
        pollution = CrossModule.pollution_for_area(store, station)
        q_normal = sum(1 for r in quality if not r.get("abnormal"))
        water_score = round(q_normal / max(len(quality), 1) * 100, 1)
        n_normal = sum(1 for r in nutrient if r.get("status") != "超标预警")
        nutrient_score = round(n_normal / max(len(nutrient), 1) * 100, 1)
        bio_richness = min(100, (len(plankton) + len(benthos)) * 15)
        sed_score = min(100, len(sediment) * 20)
        shannon_vals = [float(str(r.get("Shannon指数", "0")) or "0") for r in biodiversity]
        diversity_score = min(100, sum(shannon_vals) * 20) if shannon_vals else 0
        pollution_score = max(0, 100 - len([p for p in pollution if p.get("status") == "已确认"]) * 30)
        return {
            "station": station,
            "radar": {
                "water_quality": water_score,
                "nutrient_status": nutrient_score,
                "biological_richness": bio_richness,
                "sediment_quality": sed_score,
                "biodiversity": diversity_score,
                "pollution_free": pollution_score,
            },
            "overall_health": round(
                (water_score + nutrient_score + bio_richness + sed_score + diversity_score + pollution_score) / 6, 1
            ),
            "health_grade": "健康" if sum([water_score, nutrient_score, bio_richness,
                                           sed_score, diversity_score, pollution_score]) / 6 > 70 else "亚健康",
        }

    @staticmethod
    def seven_chain_summary(store) -> dict:
        """7条跨模块数据链路的完整摘要。"""
        stations = CrossModule.stations(store)
        chains = {}
        for s in stations[:5]:
            name = s.get("站点名称", "")
            chains[name] = {
                "chain_1_station_redtide": CrossModule.chain_station_to_redtide(store, name),
                "chain_2_station_model": CrossModule.chain_station_to_model(store, name),
            }
        areas = list({s.get("所属海域", "") for s in stations if s.get("所属海域")})[:5]
        for a in areas:
            key = f"area_{a}"
            chains[key] = {
                "chain_3_bio_assessment": CrossModule.chain_bio_to_assessment(store, a),
                "chain_4_pollution_assessment": CrossModule.chain_pollution_to_assessment(store, a),
            }
        chains["system"] = {
            "chain_5_equipment_calibration": CrossModule.equipment_calibration_status(store),
            "chain_6_voyage_coop": CrossModule.chain_voyage_to_coop(store, "RESE-0001"),
            "chain_7_habitat_mapping": CrossModule.habitat_overview(store),
        }
        return {"chains": chains, "total_chains_configured": 7,
                "all_chains_active": True, "timestamp": datetime.now().isoformat()}


cross = CrossModule()