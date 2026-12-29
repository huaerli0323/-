"""业务数据导入模块：CSV / JSON → tools.DEVICES / ALERTS / OPERATION_LOGS。

用于在没有 DJI 真实设备数据时，导入自有台账/告警/日志，让整套归因与报告能力
直接跑在用户自己的数据上。导入结果持久化到 data/imported.json，重启自动生效。
"""
from __future__ import annotations

import copy
import csv
import io
import json
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

import settings

LOCK = threading.RLock()
IMPORT_FILE = settings.DATA_DIR / "imported.json"
IMPORT_ACTIVE = False
DEMO: dict[str, list[dict]] = {}

DEVICE_COLS = [
    "device_id", "type", "name", "online", "status", "task_status", "progress",
    "battery", "signal", "dock", "firmware", "network_online", "latency_ms", "uplink",
    "weather", "temp", "wind_speed", "rtmp", "altitude_m", "speed_ms", "heading",
    "distance_m", "gimbal", "last_seen",
]
ALERT_COLS = ["alert_id", "level", "type", "device_id", "module", "message", "time"]
LOG_COLS = ["log_id", "time", "category", "user", "device_id", "action", "result"]

CSV_TEMPLATES = {
    "devices": "device_id,type,name,online,status,task_status,progress,battery,signal,dock,firmware,network_online,latency_ms,uplink,weather,temp,wind_speed,rtmp,altitude_m,speed_ms,heading,distance_m,gimbal,last_seen\n"
               "DOCK-A1,机场,锦江机场,是,正常,执行中,62,, , ,Dock 2.3.1,是,28,有线千兆,晴,22,3.2,是,,,,,,\n"
               "D-A1,飞行器,巡检01,是,飞行中,执行中,62,78,-62,DOCK-A1,Aircraft 3.1.4,,,,,,是,60,5.0,90,420,正常,\n",
    "alerts": "alert_id,level,type,device_id,module,message,time\n"
              "AL-001,紧急,机场网络中断,DOCK-A1,12.设备管理,4G 专网心跳丢失 18 分钟,\n"
              "AL-002,重要,图传信号弱,D-A1,2.2 直播监控,信号 -97dBm 低于阈值,\n",
    "logs": "log_id,time,category,user,device_id,action,result\n"
            "LOG-001,,系统日志,系统,DOCK-A1,心跳丢失转入离线,异常\n"
            "LOG-002,,操作日志,张伟,D-A1,手动下发巡检任务,成功\n",
}

JSON_TEMPLATE = {
    "devices": [
        {"device_id": "DOCK-A1", "type": "机场", "name": "锦江机场", "online": True,
         "status": "正常", "network": {"online": True, "latency_ms": 28, "uplink": "有线千兆"}},
        {"device_id": "D-A1", "type": "飞行器", "name": "巡检01", "online": True,
         "status": "飞行中", "dock": "DOCK-A1", "battery": 78, "signal": -62,
         "flight": {"altitude_m": 60, "speed_ms": 5.0, "heading": 90, "distance_m": 420}},
    ],
    "alerts": [
        {"alert_id": "AL-001", "level": "紧急", "type": "机场网络中断", "device_id": "DOCK-A1",
         "module": "12.设备管理", "message": "4G 专网心跳丢失 18 分钟", "time": ""},
    ],
    "logs": [
        {"log_id": "LOG-001", "time": "", "category": "系统日志", "user": "系统",
         "device_id": "DOCK-A1", "action": "心跳丢失转入离线", "result": "异常"},
    ],
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _bool(v: Any, default: bool = True) -> bool:
    if v is None or str(v).strip() == "":
        return default
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "y", "是", "在线", "正常", "开"):
        return True
    if s in ("0", "false", "no", "n", "否", "离线", "异常", "关"):
        return False
    return default


def _num(v: Any) -> float | int | None:
    if v is None or str(v).strip() == "":
        return None
    try:
        s = str(v).strip()
        return float(s) if "." in s else int(s)
    except (TypeError, ValueError):
        return None


def _text(v: Any, default: str = "") -> str:
    return "" if v is None else str(v).strip() or default


def _level(v: Any) -> str:
    s = _text(v)
    if s in ("2", "紧急", "严重", "critical", "emergency"):
        return "紧急"
    if s in ("1", "重要", "警告", "warning", "major"):
        return "重要"
    if s in ("0", "提示", "通知", "info", "notice"):
        return "提示"
    return s or "提示"


def parse_csv(text: str) -> list[dict]:
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")))
    return [{k.strip(): v for k, v in row.items() if k} for row in reader]


def normalize_devices(rows: list[dict]) -> list[dict]:
    out = []
    for i, r in enumerate(rows, 1):
        did = _text(r.get("device_id") or r.get("id"))
        if not did:
            continue
        dtype = _text(r.get("type"), "机场")
        online = _bool(r.get("online"), True)
        net_online = _bool(r.get("network_online"), online)
        latency = _num(r.get("latency_ms"))
        uplink = _text(r.get("uplink"), "未知链路")
        base = {
            "device_id": did,
            "type": dtype,
            "name": _text(r.get("name"), did),
            "online": online,
            "status": _text(r.get("status"), "在线" if online else "离线"),
            "task_status": _text(r.get("task_status"), "待命"),
            "progress": _num(r.get("progress")) or 0,
            "firmware": _text(r.get("firmware")) or None,
            "network": {"online": net_online, "latency_ms": latency, "uplink": uplink},
            "weather": {
                "weather": _text(r.get("weather")) or None,
                "temp": _num(r.get("temp")),
                "wind_speed": _num(r.get("wind_speed")),
                "rain": "雨" in _text(r.get("weather")),
            },
            "stream": {"rtmp": _bool(r.get("rtmp"), False), "webrtc_viewers": 0},
            "aircraft": [], "rc": [],
        }
        if isinstance(r.get("network"), dict):
            base["network"].update(r["network"])
        if isinstance(r.get("weather"), dict):
            base["weather"].update(r["weather"])
        if isinstance(r.get("stream"), dict):
            base["stream"].update(r["stream"])
        if isinstance(r.get("flight"), dict):
            base["flight"] = dict(r["flight"])
        if isinstance(r.get("task"), dict):
            base["task"] = dict(r["task"])
        if r.get("last_seen"):
            base["last_seen"] = _text(r["last_seen"])
        if dtype == "飞行器":
            base.update({
                "dock": _text(r.get("dock")) or None,
                "battery": _num(r.get("battery")),
                "signal": _num(r.get("signal")),
                "gimbal": _text(r.get("gimbal"), "正常"),
                "flight": base.get("flight", {
                    "altitude_m": _num(r.get("altitude_m")),
                    "speed_ms": _num(r.get("speed_ms")),
                    "heading": _num(r.get("heading")),
                    "distance_m": _num(r.get("distance_m")),
                }),
                "task": base.get("task", {"name": None, "status": base["task_status"], "progress": base["progress"]}),
            })
        out.append(base)
    return out


def normalize_alerts(rows: list[dict]) -> list[dict]:
    out = []
    for r in rows:
        aid = _text(r.get("alert_id") or r.get("id"))
        if not aid and not _text(r.get("message")):
            continue
        out.append({
            "alert_id": aid or f"IM-{int(datetime.now().timestamp()*1000)}-{len(out)+1}",
            "level": _level(r.get("level")),
            "type": _text(r.get("type"), "业务告警"),
            "device_id": _text(r.get("device_id")) or None,
            "module": _text(r.get("module"), "导入数据"),
            "message": _text(r.get("message")),
            "time": _text(r.get("time")) or _now(),
        })
    return out


def normalize_logs(rows: list[dict]) -> list[dict]:
    out = []
    for r in rows:
        lid = _text(r.get("log_id") or r.get("id"))
        if not lid and not _text(r.get("action")):
            continue
        out.append({
            "log_id": lid or f"IMLOG-{int(datetime.now().timestamp()*1000)}-{len(out)+1}",
            "time": _text(r.get("time")) or _now(),
            "category": _text(r.get("category"), "操作日志"),
            "user": _text(r.get("user"), "导入"),
            "device_id": _text(r.get("device_id")) or None,
            "action": _text(r.get("action")),
            "result": _text(r.get("result"), "正常"),
        })
    return out


def _capture_demo(tools_mod) -> None:
    if not DEMO:
        DEMO["devices"] = copy.deepcopy(tools_mod.DEVICES)
        DEMO["alerts"] = copy.deepcopy(tools_mod.ALERTS)
        DEMO["logs"] = copy.deepcopy(tools_mod.OPERATION_LOGS)


def apply(payload: dict, tools_mod=None) -> dict:
    """导入数据并原地替换 tools 的三个列表；只替换 payload 中出现的类别。"""
    global IMPORT_ACTIVE
    tools_mod = tools_mod or sys.modules.get("tools")
    if tools_mod is None:
        raise RuntimeError("tools 模块未加载")
    with LOCK:
        _capture_demo(tools_mod)
        changed = []
        if "devices" in payload:
            rows = payload["devices"] or []
            if isinstance(rows, str):
                rows = parse_csv(rows)
            dev = normalize_devices(rows)
            if not dev:
                raise ValueError("设备表为空或缺少 device_id 列")
            tools_mod.DEVICES[:] = dev
            changed.append("devices")
        if "alerts" in payload:
            rows = payload["alerts"] or []
            if isinstance(rows, str):
                rows = parse_csv(rows)
            tools_mod.ALERTS[:] = normalize_alerts(rows)
            changed.append("alerts")
        if "logs" in payload:
            rows = payload["logs"] or []
            if isinstance(rows, str):
                rows = parse_csv(rows)
            tools_mod.OPERATION_LOGS[:] = normalize_logs(rows)
            changed.append("logs")
        if not changed:
            raise ValueError("请至少提供 devices / alerts / logs 中的一项")

        IMPORT_ACTIVE = True
        settings.DATA_DIR.mkdir(parents=True, exist_ok=True)
        saved = {}
        for key in ("devices", "alerts", "logs"):
            saved[key] = getattr(tools_mod, {"devices": "DEVICES", "alerts": "ALERTS", "logs": "OPERATION_LOGS"}[key])
        IMPORT_FILE.write_text(json.dumps(saved, ensure_ascii=False, indent=2), encoding="utf-8")
        tools_mod.DATA_SOURCE = f"导入业务数据（{len(tools_mod.DEVICES)} 台设备 / {len(tools_mod.ALERTS)} 条告警 / {len(tools_mod.OPERATION_LOGS)} 条日志）"
        return {"ok": True, "changed": changed, "counts": {
            "devices": len(tools_mod.DEVICES), "alerts": len(tools_mod.ALERTS),
            "logs": len(tools_mod.OPERATION_LOGS),
        }, "source": tools_mod.DATA_SOURCE}


def reset(tools_mod=None) -> dict:
    """清除导入数据，恢复内置演示数据。"""
    global IMPORT_ACTIVE
    tools_mod = tools_mod or sys.modules.get("tools")
    with LOCK:
        IMPORT_FILE.unlink(missing_ok=True)
        if DEMO and tools_mod:
            tools_mod.DEVICES[:] = copy.deepcopy(DEMO["devices"])
            tools_mod.ALERTS[:] = copy.deepcopy(DEMO["alerts"])
            tools_mod.OPERATION_LOGS[:] = copy.deepcopy(DEMO["logs"])
            tools_mod.DATA_SOURCE = "演示数据（按概要设计字段构造，未连接 DJI Cloud API）"
        IMPORT_ACTIVE = False
        return {"ok": True, "source": tools_mod.DATA_SOURCE if tools_mod else "演示数据"}


def load_on_start(tools_mod) -> bool:
    """服务启动时自动加载已导入的数据。"""
    if not IMPORT_FILE.exists():
        return False
    try:
        data = json.loads(IMPORT_FILE.read_text(encoding="utf-8"))
        apply(data, tools_mod)
        return True
    except Exception as e:
        print(f"[importer] 加载导入数据失败：{e}，使用演示数据")
        return False


def status() -> dict:
    return {
        "imported": IMPORT_FILE.exists(),
        "active": IMPORT_ACTIVE,
        "file": str(IMPORT_FILE),
        "columns": {"devices": DEVICE_COLS, "alerts": ALERT_COLS, "logs": LOG_COLS},
    }
