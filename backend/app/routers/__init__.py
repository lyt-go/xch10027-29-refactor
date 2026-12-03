"""业务路由汇总：所有模块共用一套资源路由，由领域服务完成分派。"""
from __future__ import annotations

from app.routers import scope_check, resource, analysis, stats

# 范围核对路由先注册：它的 /api/analysis/scope-check 是两段路径，
# 否则会被通用资源路由的 /{module}/{entry_id} 抢走。
ROUTERS = [scope_check, resource, analysis, stats]