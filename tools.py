"""设备异常诊断工具注册表：设备/告警/日志查询、多源关联归因与诊断报告。

字段口径对齐《低空管理演示平台概要设计 V2.0.1》：
- 2.2.2 态势感知：机场任务状态、作业进度、告警信息、在线飞行器/遥控器、人员
- 2.2 直播监控：无人机直播小窗（电量、信号质量、飞行参数）、机场直播小窗（网络状态、气象参数）
- 5.多路直播：RTMP 推流 → 阿里云直播流 → SRS → WebRTC
- 9.低空管控：探测预警
- 12.设备管理：遥控器/飞行器/机场列表、状态监控、设备字典
- 13.系统管理：登录日志、操作日志
"""
from __future__ import annotations

import copy
import json
import threading
import time
import uuid
from datetime import datetime, timedelta
from typing import Any, Callable

import settings

# ============ 演示数据（按概要设计字段构造，可替换为 DJI Cloud API 实时数据）============
DATA_SOURCE = "演示数据（按概要设计字段构造，未连接 DJI Cloud API）"

def _ts(minutes_ago: int) -> str:
    return (datetime.now() - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%d %H:%M:%S")


DEVICES: list[dict] = [
    # 机场（DJI Dock）
    {
        "device_id": "DOCK-01", "type": "机场", "name": "锦江巡检机场", "online": True,
        "status": "正常", "task_status": "执行中", "progress": 62,
        "network": {"online": True, "latency_ms": 28, "uplink": "有线千兆"},
        "weather": {"temp": 22, "wind_speed": 3.2, "weather": "晴", "rain": False},
        "stream": {"rtmp": True, "webrtc_viewers": 2},
        "aircraft": ["D-001", "D-002"], "rc": ["RC-01"], "firmware": "Dock 2.3.1",
    },
    {
        "device_id": "DOCK-02", "type": "机场", "name": "青羊应急机场", "online": True,
        "status": "正常", "task_status": "待命", "progress": 0,
        "network": {"online": True, "latency_ms": 41, "uplink": "4G 专网"},
        "weather": {"temp": 21, "wind_speed": 4.5, "weather": "多云", "rain": False},
        "stream": {"rtmp": False, "webrtc_viewers": 0},
        "aircraft": ["D-004"], "rc": ["RC-02"], "firmware": "Dock 2.3.1",
    },
    {
        "device_id": "DOCK-03", "type": "机场", "name": "城南高架机场", "online": False,
        "status": "离线", "task_status": "中断", "progress": 35,
        "network": {"online": False, "latency_ms": None, "uplink": "4G 专网"},
        "weather": {"temp": 20, "wind_speed": 5.0, "weather": "多云", "rain": False},
        "stream": {"rtmp": False, "webrtc_viewers": 0},
        "aircraft": ["D-007"], "rc": ["RC-03"], "firmware": "Dock 2.2.8",
        "last_seen": _ts(18),
    },
    # 飞行器
    {
        "device_id": "D-001", "type": "飞行器", "name": "巡检 01 号", "online": True,
        "status": "飞行中", "dock": "DOCK-01", "battery": 78, "signal": -62,
        "flight": {"altitude_m": 60, "speed_ms": 5.0, "heading": 90, "distance_m": 420},
        "task": {"name": "锦江河道巡检", "status": "执行中", "progress": 62},
        "stream": {"rtmp": True, "quality": "1080p", "bitrate_mbps": 2.0, "webrtc_delay_ms": 310},
        "gimbal": "正常", "firmware": "Aircraft 3.1.4",
    },
    {
        "device_id": "D-002", "type": "飞行器", "name": "巡检 02 号", "online": True,
        "status": "返航中", "dock": "DOCK-01", "battery": 14, "signal": -71,
        "flight": {"altitude_m": 45, "speed_ms": 6.2, "heading": 210, "distance_m": 980},
        "task": {"name": "锦江东段巡检", "status": "低电量自动返航", "progress": 71},
        "stream": {"rtmp": True, "quality": "720p", "bitrate_mbps": 2.0, "webrtc_delay_ms": 340},
        "gimbal": "正常", "firmware": "Aircraft 3.1.4",
    },
    {
        "device_id": "D-004", "type": "飞行器", "name": "应急 04 号", "online": True,
        "status": "待命", "dock": "DOCK-02", "battery": 96, "signal": -58,
        "flight": {"altitude_m": 0, "speed_ms": 0, "heading": 0, "distance_m": 0},
        "task": {"name": None, "status": "待命", "progress": 0},
        "stream": {"rtmp": False, "quality": None, "bitrate_mbps": 0, "webrtc_delay_ms": None},
        "gimbal": "正常", "firmware": "Aircraft 3.1.4",
    },
    {
        "device_id": "D-005", "type": "飞行器", "name": "测绘 05 号", "online": True,
        "status": "任务暂停", "dock": "DOCK-02", "battery": 65, "signal": -66,
        "flight": {"altitude_m": 80, "speed_ms": 0, "heading": 45, "distance_m": 610},
        "task": {"name": "青羊正射影像采集", "status": "暂停", "progress": 44},
        "stream": {"rtmp": True, "quality": "1080p", "bitrate_mbps": 2.0, "webrtc_delay_ms": 360},
        "gimbal": "离线", "firmware": "Aircraft 3.1.2",
    },
    {
        "device_id": "D-007", "type": "飞行器", "name": "高架 07 号", "online": True,
        "status": "悬停待命", "dock": "DOCK-03", "battery": 52, "signal": -97,
        "flight": {"altitude_m": 55, "speed_ms": 0, "heading": 180, "distance_m": 2150},
        "task": {"name": "城南高架桥巡检", "status": "超时中断", "progress": 35},
        "stream": {"rtmp": False, "quality": None, "bitrate_mbps": 0, "webrtc_delay_ms": None},
        "gimbal": "正常", "firmware": "Aircraft 3.1.2",
    },
    # 遥控器
    {"device_id": "RC-01", "type": "遥控器", "name": "1 号遥控器", "online": True, "status": "空闲", "operator": "张伟", "battery": 88, "firmware": "RC Pro 2.1.0"},
    {"device_id": "RC-02", "type": "遥控器", "name": "2 号遥控器", "online": True, "status": "空闲", "operator": "李娜", "battery": 73, "firmware": "RC Pro 2.1.0"},
    {"device_id": "RC-03", "type": "遥控器", "name": "3 号遥控器", "online": False, "status": "离线", "operator": "王强", "battery": 21, "firmware": "RC Pro 2.0.6", "last_seen": _ts(18)},
]

ALERTS: list[dict] = [
    {"alert_id": "AL-2001", "level": "紧急", "type": "机场网络中断", "device_id": "DOCK-03", "module": "2.2.2 态势感知 / 12.设备管理", "message": "机场上行链路断开，心跳超时 18 分钟", "time": _ts(18)},
    {"alert_id": "AL-2002", "level": "紧急", "type": "直播推流中断", "device_id": "D-007", "module": "5.多路直播", "message": "RTMP 推流断开，SRS 拉流失败，WebRTC 画面黑屏", "time": _ts(17)},
    {"alert_id": "AL-2003", "level": "重要", "type": "图传信号弱", "device_id": "D-007", "module": "2.2 直播监控", "message": "信号质量 -97dBm，低于 -90dBm 阈值", "time": _ts(20)},
    {"alert_id": "AL-2004", "level": "重要", "type": "任务超时", "device_id": "D-007", "module": "4.任务规划", "message": "任务「城南高架桥巡检」执行超时，进度停在 35%", "time": _ts(15)},
    {"alert_id": "AL-2005", "level": "重要", "type": "低电量预警", "device_id": "D-002", "module": "2.2 直播监控", "message": "电量 14%，已触发低电量自动返航", "time": _ts(6)},
    {"alert_id": "AL-2006", "level": "重要", "type": "负载离线", "device_id": "D-005", "module": "2.3 虚拟座舱", "message": "云台自检失败，拍照/变焦指令不可用", "time": _ts(32)},
    {"alert_id": "AL-2007", "level": "提示", "type": "探测预警", "device_id": "D-005", "module": "9.低空管控", "message": "作业区域附近监测到未知飞行器活动", "time": _ts(28)},
    {"alert_id": "AL-2008", "level": "提示", "type": "固件版本落后", "device_id": "DOCK-03", "module": "12.设备管理", "message": "固件 2.2.8 低于推荐版本 2.3.1", "time": _ts(120)},
]

OPERATION_LOGS: list[dict] = [
    {"log_id": "LOG-01", "time": _ts(22), "category": "操作日志", "user": "王强", "device_id": "DOCK-03", "action": "手动下发任务「城南高架桥巡检」", "result": "成功"},
    {"log_id": "LOG-02", "time": _ts(18), "category": "系统日志", "user": "系统", "device_id": "DOCK-03", "action": "4G 专网心跳丢失，设备转入离线", "result": "异常"},
    {"log_id": "LOG-03", "time": _ts(17), "category": "系统日志", "user": "SRS", "device_id": "D-007", "action": "从阿里云直播流拉流失败（rtmp://live/dock_DOCK-03）", "result": "异常"},
    {"log_id": "LOG-04", "time": _ts(15), "category": "系统日志", "user": "任务调度", "device_id": "D-007", "action": "任务执行超时，自动置为中断", "result": "异常"},
    {"log_id": "LOG-05", "time": _ts(32), "category": "操作日志", "user": "李娜", "device_id": "D-005", "action": "云台自检指令下发", "result": "失败"},
    {"log_id": "LOG-06", "time": _ts(6), "category": "系统日志", "user": "飞控", "device_id": "D-002", "action": "电量低于 15% 阈值，触发自动返航", "result": "正常"},
    {"log_id": "LOG-07", "time": _ts(45), "category": "登录日志", "user": "张伟", "device_id": None, "action": "Web 端登录成功", "result": "成功"},
]

# ============ 归因知识库：特征 → 根因 / 证据 / 处置 ============
CAUSE_RULES = [
    {
        "id": "dock_network_down",
        "category": "网络链路",
        "match": lambda d, alerts, logs: d.get("type") == "机场" and not d.get("network", {}).get("online"),
        "root_cause": "机场上行链路（4G 专网）中断，导致心跳丢失、任务下发失败，并连带其下属飞行器图传与直播推流中断。",
        "actions": [
            "检查机场 4G 专网 SIM 卡流量、信号强度与天线连接，必要时切换备用链路",
            "重启机场网络模块并确认心跳恢复（目标延迟 <100ms）",
            "链路恢复后重新下发未完成航线任务，核对断点续飞进度",
            "检查 {id} 固件版本（当前 {fw}），旧版存在网络重连缺陷时建议升级至推荐版本",
        ],
    },
    {
        "id": "relay_weak_signal",
        "category": "图传链路",
        "match": lambda d, alerts, logs: d.get("type") == "飞行器" and (d.get("signal") or 0) <= -90,
        "root_cause": "信号质量 {signal}dBm（低于 -90dBm 阈值），叠加所属机场链路状态异常，图传与 RTMP 推流可能同时不可用。",
        "actions": [
            "优先恢复所属机场 {dock} 的上行网络",
            "让飞行器向所属机场方向前移或降低高度以改善图传，信号恢复到 -85dBm 以上",
            "排查作业区金属结构、建筑物遮挡或 4G 干扰，必要时调整航线避开遮挡区",
            "确认 RTMP 推流恢复后，在 Web 端验证 WebRTC 画面与延迟",
        ],
    },
    {
        "id": "low_battery_rtl",
        "category": "电源与电池",
        "match": lambda d, alerts, logs: d.get("type") == "飞行器" and (d.get("battery") or 100) <= 20,
        "root_cause": "电量 {battery}% 低于飞控低电量阈值，触发低电量自动返航，属预期安全动作而非设备故障。",
        "actions": [
            "跟踪返航进度，确认安全降落至 {dock}",
            "检查电池循环次数与内阻，评估是否需要更换",
            "后续航线规划预留 20% 以上电量余量，或缩短单架次时长",
        ],
    },
    {
        "id": "gimbal_offline",
        "category": "载荷与云台",
        "match": lambda d, alerts, logs: d.get("gimbal") == "离线",
        "root_cause": "云台自检失败导致负载离线，拍照、录像、变焦指令不可用；飞行器本体与图传正常。",
        "actions": [
            "执行云台重新自检或重启飞行器负载模块",
            "检查云台排线、减震球与固件版本（当前 {fw}），必要时升级至推荐版本",
            "自检通过后先做一次拍照测试，再恢复航拍采集任务",
        ],
    },
    {
        "id": "stream_interrupt",
        "category": "流媒体链路",
        "match": lambda d, alerts, logs: d.get("type") == "飞行器" and d.get("task", {}).get("status") == "超时中断",
        "root_cause": "上游推流链路中断（机场网络故障 → RTMP 推流断开 → 阿里云拉流失败 → SRS 无法转 WebRTC），同时任务调度超时中断。",
        "actions": [
            "按 5.2 数据流逐段排查：设备推流 → 阿里云直播流 → SRS 拉流 → 浏览器播放",
            "核对推流地址 rtmp://server-ip:1935/live/drone_{device_id} 与设备 ID 是否匹配",
            "在 SRS 服务器查看拉流日志与转码负载（RTX 4060 占用率）",
        ],
    },
]

TOOL_LABELS = {
    "list_devices": "查询设备列表",
    "get_device_detail": "查看设备详情",
    "get_alerts": "查询告警列表",
    "query_operation_logs": "查询操作/登录日志",
    "diagnose_anomaly": "多源关联归因",
    "generate_diagnosis_report": "生成诊断报告",
}

TOOL_SPECS = [
    {
        "type": "function",
        "function": {
            "name": "list_devices",
            "description": "查询无人机、机场、遥控器列表及在线/异常状态，可按类型或状态筛选。对应概要设计 2.2.2 态势感知与 12.设备管理。",
            "parameters": {
                "type": "object",
                "properties": {
                    "device_type": {"type": "string", "description": "可选：飞行器 / 机场 / 遥控器", "enum": ["飞行器", "机场", "遥控器"]},
                    "status": {"type": "string", "description": "可选：在线 / 离线 / 异常 或具体状态关键词"},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_device_detail",
            "description": "查看单台设备的完整状态：电量、信号质量、飞行参数、网络、气象、推流、任务进度、云台、固件。",
            "parameters": {
                "type": "object",
                "properties": {"device_id": {"type": "string", "description": "设备编号，如 DOCK-03、D-007"}},
                "required": ["device_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_alerts",
            "description": "查询告警与探测预警列表，可按级别、设备、关键词筛选。对应态势感知预警列表与 9.低空管控探测预警。",
            "parameters": {
                "type": "object",
                "properties": {
                    "level": {"type": "string", "description": "可选：紧急 / 重要 / 提示", "enum": ["紧急", "重要", "提示"]},
                    "device_id": {"type": "string", "description": "可选：按设备编号筛选"},
                    "keyword": {"type": "string", "description": "可选：按告警类型或内容关键词筛选"},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_operation_logs",
            "description": "查询操作日志、系统日志与登录日志，用于还原异常发生前后的操作时序。对应 13.系统管理。",
            "parameters": {
                "type": "object",
                "properties": {
                    "device_id": {"type": "string", "description": "可选：按设备编号筛选"},
                    "category": {"type": "string", "description": "可选：操作日志 / 系统日志 / 登录日志"},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "diagnose_anomaly",
            "description": "核心归因工具：聚合设备状态、告警、操作日志与推流链路，输出根因、置信度、证据链、影响范围和处置建议。",
            "parameters": {
                "type": "object",
                "properties": {"device_id": {"type": "string", "description": "可选：指定设备编号；留空则自动扫描全部异常设备"}},
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "generate_diagnosis_report",
            "description": "基于最近一次诊断结果生成结构化 Markdown 诊断报告，可作为工单草稿。",
            "parameters": {
                "type": "object",
                "properties": {"device_id": {"type": "string", "description": "可选：指定设备；留空则汇总最近诊断"}},
            },
        },
    },
]


class RunContext:
    def __init__(self) -> None:
        self.logs: list[dict] = []
        self.last_diagnosis: dict | None = None


def _summary_device(d: dict) -> dict:
    """设备摘要，供列表展示。"""
    out = {
        "device_id": d["device_id"], "type": d["type"], "name": d["name"],
        "online": d["online"], "status": d["status"],
    }
    for key in ("battery", "signal", "dock", "task", "network", "gimbal"):
        if key in d:
            out[key] = d[key]
    return out


def _format_device_detail(d: dict) -> str:
    lines = [f"### {d['name']}（{d['device_id']} · {d['type']}）",
             f"- 在线状态：{'在线' if d['online'] else '离线'}，运行状态：{d['status']}"]
    if "battery" in d:
        lines.append(f"- 电量：{d['battery']}%，信号质量：{d['signal']}dBm")
    if "flight" in d:
        f = d["flight"]
        lines.append(f"- 飞行参数：高度 {f['altitude_m']}m，速度 {f['speed_ms']}m/s，距机场 {f['distance_m']}m")
    if "task" in d:
        lines.append(f"- 任务：{d['task']['name'] or '无'}（{d['task']['status']}，进度 {d['task']['progress']}%）")
    if "stream" in d:
        s = d["stream"]
        lines.append(f"- 直播：RTMP {'推流中' if s.get('rtmp') else '未推流'}"
                     + (f"，{s.get('quality')} / {s.get('bitrate_mbps')}Mbps" if s.get("quality") else ""))
    if "network" in d:
        n = d["network"]
        lines.append(f"- 网络：{'在线' if n['online'] else '中断'}"
                     + (f"，延迟 {n['latency_ms']}ms" if n.get("latency_ms") is not None else "")
                     + f"，链路 {n.get('uplink')}")
    if "weather" in d:
        w = d["weather"]
        lines.append(f"- 气象：{w['weather']} {w['temp']}°C，风速 {w['wind_speed']}m/s")
    if "gimbal" in d:
        lines.append(f"- 云台：{d['gimbal']}")
    lines.append(f"- 固件：{d.get('firmware', '未知')}")
    return "\n".join(lines)


def _find_device(device_id: str) -> dict | None:
    for d in DEVICES:
        if d["device_id"].lower() == (device_id or "").strip().lower():
            return d
    # 允许按名称模糊匹配
    for d in DEVICES:
        if device_id and device_id.strip() in d["name"]:
            return d
    return None


def _related_evidence(d: dict, alerts: list[dict], logs: list[dict]) -> list[str]:
    did = d["device_id"]
    evidence = [f"设备 {did}（{d['name']}）当前状态：{d['status']}，在线={'是' if d['online'] else '否'}"]
    for a in alerts:
        evidence.append(f"[{a['level']}告警 {a['alert_id']}] {a['module']}：{a['message']}（{a['time']}）")
    for lg in logs:
        evidence.append(f"[{lg['category']} {lg['time']}] {lg['user']}：{lg['action']} → {lg['result']}")
    if d.get("type") == "飞行器" and d.get("dock"):
        dock = _find_device(d["dock"])
        if dock and not dock["network"]["online"]:
            evidence.append(f"关联机场 {dock['device_id']} 上行网络中断，心跳丢失于 {dock.get('last_seen', '未知')}")
    return evidence


def _diagnose_one(d: dict, ctx: RunContext) -> dict:
    alerts = [a for a in ALERTS if a["device_id"] == d["device_id"]]
    logs = [lg for lg in OPERATION_LOGS if lg.get("device_id") == d["device_id"]]
    causes = [r for r in CAUSE_RULES if r["match"](d, alerts, logs)]
    if not causes:
        return {"device_id": d["device_id"], "name": d["name"], "has_anomaly": False,
                "root_cause": "未发现异常，设备运行正常。", "confidence": 1.0,
                "category": "正常", "evidence": [], "actions": [], "related_alerts": []}
    # 多因时按知识库顺序取主因，其余作为伴随因素
    primary = causes[0]
    evidence = _related_evidence(d, alerts, logs)
    confidence = min(0.97, 0.82 + 0.03 * len(alerts) + 0.02 * len(logs))
    fmt = {
        "id": d.get("device_id", "?"),
        "fw": d.get("firmware") or "未知",
        "signal": d.get("signal") if d.get("signal") is not None else "未知",
        "battery": d.get("battery") if d.get("battery") is not None else "未知",
        "dock": d.get("dock") or "所属机场",
    }
    def _fill(s: str) -> str:
        try:
            return s.format(**fmt)
        except Exception:
            return s
    return {
        "device_id": d["device_id"], "name": d["name"], "type": d["type"],
        "has_anomaly": True, "category": primary["category"],
        "root_cause": _fill(primary["root_cause"]), "confidence": round(confidence, 2),
        "evidence": evidence,
        "actions": [_fill(a) for a in primary["actions"]],
        "related_alerts": [a["alert_id"] for a in alerts],
        "contributing_causes": [c["category"] for c in causes[1:]],
    }


def _anomalous_devices() -> list[dict]:
    """按规则判断是否异常，而非只看 online 字段。"""
    out = []
    for d in DEVICES:
        alerts = [a for a in ALERTS if a["device_id"] == d["device_id"]]
        rules_hit = any(r["match"](d, alerts, []) for r in CAUSE_RULES)
        if not d["online"] or alerts or rules_hit:
            out.append(d)
    return out


# ============ 工具实现 ============
def tool_list_devices(args: dict, ctx: RunContext) -> dict:
    items = copy.deepcopy(DEVICES)
    t = args.get("device_type")
    if t:
        items = [d for d in items if d["type"] == t]
    st = args.get("status")
    if st:
        key = st.strip()
        if key in ("异常", "离线"):
            items = _anomalous_devices() if key == "异常" else [d for d in items if not d["online"]]
        else:
            items = [d for d in items if key in (d.get("status") or "")]
    return {
        "source": DATA_SOURCE, "total": len(items),
        "online_count": sum(1 for d in items if d["online"]),
        "anomalous_count": len(_anomalous_devices()),
        "devices": [_summary_device(d) for d in items],
    }


def tool_get_device_detail(args: dict, ctx: RunContext) -> dict:
    did = str(args.get("device_id") or "").strip()
    d = _find_device(did)
    if not d:
        return {"ok": False, "error": f"未找到设备：{did}"}
    return {"ok": True, "source": DATA_SOURCE, "device": d, "text": _format_device_detail(d),
            "alerts": [a for a in ALERTS if a["device_id"] == d["device_id"]]}


def tool_get_alerts(args: dict, ctx: RunContext) -> dict:
    items = copy.deepcopy(ALERTS)
    if args.get("level"):
        items = [a for a in items if a["level"] == args["level"]]
    if args.get("device_id"):
        items = [a for a in items if a["device_id"] == args["device_id"]]
    if args.get("keyword"):
        kw = str(args["keyword"]).strip()
        items = [a for a in items if kw in a["type"] or kw in a["message"]]
    return {"source": DATA_SOURCE, "total": len(items),
            "by_level": {lv: sum(1 for a in items if a["level"] == lv) for lv in ("紧急", "重要", "提示")},
            "alerts": items}


def tool_query_logs(args: dict, ctx: RunContext) -> dict:
    items = copy.deepcopy(OPERATION_LOGS)
    if args.get("device_id"):
        items = [lg for lg in items if lg.get("device_id") == args["device_id"]]
    if args.get("category"):
        items = [lg for lg in items if lg["category"] == args["category"]]
    return {"source": DATA_SOURCE, "total": len(items), "logs": items}


def tool_diagnose(args: dict, ctx: RunContext) -> dict:
    did = str(args.get("device_id") or "").strip()
    if did:
        d = _find_device(did)
        if not d:
            return {"ok": False, "error": f"未找到设备：{did}"}
        result = _diagnose_one(d, ctx)
        results = [result]
    else:
        results = [_diagnose_one(d, ctx) for d in _anomalous_devices()]
    payload = {
        "ok": True, "source": DATA_SOURCE,
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "count": len(results),
        "anomalies": [r for r in results if r.get("has_anomaly")],
        "diagnoses": results,
    }
    ctx.last_diagnosis = payload
    return payload


def tool_report(args: dict, ctx: RunContext) -> dict:
    diag = ctx.last_diagnosis
    if args.get("device_id") or not diag:
        res = tool_diagnose({"device_id": args.get("device_id") or ""}, ctx)
        diag = ctx.last_diagnosis or res
    items = [r for r in diag.get("diagnoses", []) if r.get("has_anomaly")]
    lines = ["# 低空设备异常诊断报告", "",
             f"- 生成时间：{diag.get('generated_at')}",
             f"- 数据来源：{DATA_SOURCE}",
             f"- 异常设备数：{len(items)}", ""]
    for i, r in enumerate(items, 1):
        lines.append(f"## {i}. {r['name']}（{r['device_id']}）· {r['category']}")
        lines.append(f"- **根因**：{r['root_cause']}")
        lines.append(f"- **置信度**：{r['confidence']}")
        if r.get("contributing_causes"):
            lines.append(f"- **伴随因素**：{'、'.join(r['contributing_causes'])}")
        lines.append(f"- **关联告警**：{', '.join(r['related_alerts']) or '无'}")
        lines.append("- **证据链**：")
        for e in r["evidence"]:
            lines.append(f"  - {e}")
        lines.append("- **处置建议**：")
        for j, a in enumerate(r["actions"], 1):
            lines.append(f"  {j}. {a}")
        lines.append("")
    report_id = "DR-" + uuid.uuid4().hex[:8]
    return {"ok": True, "report_id": report_id, "markdown": "\n".join(lines),
            "anomaly_count": len(items), "source": DATA_SOURCE}


HANDLERS: dict[str, Callable[[dict, RunContext], dict]] = {
    "list_devices": tool_list_devices,
    "get_device_detail": tool_get_device_detail,
    "get_alerts": tool_get_alerts,
    "query_operation_logs": tool_query_logs,
    "diagnose_anomaly": tool_diagnose,
    "generate_diagnosis_report": tool_report,
}


def execute(name: str, arguments: dict | None, ctx: RunContext) -> dict:
    fn = HANDLERS.get(name)
    if not fn:
        return {"ok": False, "error": f"未知工具：{name}"}
    return fn(arguments or {}, ctx)


def tool_names() -> list[str]:
    return list(HANDLERS)


# ============ 态势面板数据 ============
def dashboard() -> dict:
    anomalies = _anomalous_devices()
    return {
        "source": DATA_SOURCE,
        "total_devices": len(DEVICES),
        "online_devices": sum(1 for d in DEVICES if d["online"]),
        "anomalous_devices": len(anomalies),
        "alert_count": len(ALERTS),
        "alert_by_level": {lv: sum(1 for a in ALERTS if a["level"] == lv) for lv in ("紧急", "重要", "提示")},
        "devices": [_summary_device(d) for d in DEVICES],
        "alerts": ALERTS,
    }


# ============ DJI 上云 API 2 数据源切换（可选）============
def attach_dji_source() -> bool:
    """设置 DJI_SOURCE=dji 与 DJI_MQTT_HOST 后，原地切换为真实设备数据。"""
    import os
    import sys
    if os.environ.get("DJI_SOURCE", "demo").strip().lower() not in ("dji", "1", "true"):
        return False
    try:
        import dji_adapter
        ok = dji_adapter.start(sys.modules[__name__])
        if ok:
            dji_adapter.refresh_snapshot(sys.modules[__name__])
        return ok
    except Exception as e:
        print(f"[tools] DJI 数据源接入失败：{e}，保持演示数据")
        return False
