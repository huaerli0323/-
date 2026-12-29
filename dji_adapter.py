"""DJI 上云 API 2 只读对接层（MQTT 桥接 → 云巡诊断 Agent）。

设计原则：
1. 只读：仅订阅集成商 Broker (152) 的上行 Topic，绝不下发 services / property.set，
   因此不需要飞行控制权、不需要配置 reply 桥、不会触发双云 requests 应答竞争。
2. 最小侵入：启动成功后原地替换 tools.DEVICES / ALERTS / OPERATION_LOGS 三个列表，
   归因规则 CAUSE_RULES、Agent 主循环、前端工作台全部无需改动。
3. 可降级：未配置 DJI_SOURCE=dji 或 Broker 不可达时，自动保持演示数据。

环境变量：
  DJI_SOURCE=dji                 启用真实数据（默认 demo）
  DJI_MQTT_HOST=10.x.x.152       集成商自有 Broker 地址
  DJI_MQTT_PORT=1883
  DJI_MQTT_USER / DJI_MQTT_PASSWORD  可选（152 默认匿名）
  DJI_OSD_TIMEOUT_SEC=90         osd 超时判定离线（桥接无法转发 $events/client_disconnected）
  DJI_HMS_JSON=/path/hms.json    可选，大疆官方告警文案查询 json，用于把告警码翻译成中文
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections import deque
from datetime import datetime
from typing import Any

TOPICS = [
    "thing/product/+/osd",            # 遥测：电量、信号、飞行、网络、气象、推流（约 0.5Hz）
    "thing/product/+/state",          # 设备状态
    "thing/product/+/events",         # 事件：hms 告警 / fileupload_progress / *_progress
    "thing/product/+/services_reply", # 命令回包（只读观测，用于日志）
    "sys/product/+/status",           # 设备拓扑 update_topo
]

HMS_LEVEL = {0: "提示", 1: "重要", 2: "紧急"}
LOCK = threading.RLock()
DEVICES: dict[str, dict] = {}
ALERTS: deque[dict] = deque(maxlen=300)
LOGS: deque[dict] = deque(maxlen=500)
LAST_SEEN: dict[str, float] = {}
STATS: dict[str, int] = {"osd": 0, "state": 0, "events": 0, "hms": 0, "topo": 0, "reply": 0}
HMS_TEXT: dict[str, str] = {}
_started = False
_tools = None


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _num(v, default=None):
    try:
        return float(v) if isinstance(v, str) and "." in v else int(v)
    except (TypeError, ValueError):
        return default


def _pick(d: dict, *keys, default=None):
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return default


def load_hms_json(path: str | None) -> None:
    """加载大疆官方 hms.json（告警码 → 中文文案）。"""
    global HMS_TEXT
    if not path or not os.path.exists(path):
        return
    try:
        raw = json.load(open(path, encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("list") or raw.get("data") or []
        for it in items:
            if isinstance(it, dict):
                code = it.get("code") or it.get("hms_code")
                text = it.get("text") or it.get("message") or it.get("desc") or it.get("name")
                if code and text:
                    HMS_TEXT[str(code)] = str(text)
    except Exception as e:
        print(f"[dji_adapter] hms.json 加载失败: {e}")


def _sn_from_topic(topic: str) -> str:
    parts = topic.split("/")
    # thing/product/{sn}/... 或 sys/product/{sn}/...
    return parts[2] if len(parts) >= 3 else ""


def _ensure_device(sn: str, dtype: str = "机场") -> dict:
    if sn not in DEVICES:
        dev = {
            "device_id": sn, "type": dtype, "name": sn, "online": True,
            "status": "正常", "task_status": "待命", "progress": 0,
            "network": {"online": True, "latency_ms": None, "uplink": "DJI Cloud API 2"},
            "weather": {"temp": None, "wind_speed": None, "weather": None, "rain": None},
            "stream": {"rtmp": False, "webrtc_viewers": 0},
            "aircraft": [], "rc": [], "firmware": None,
        }
        if dtype == "飞行器":
            dev.update({
                "dock": None, "battery": None, "signal": None,
                "flight": {"altitude_m": None, "speed_ms": None, "heading": None, "distance_m": None},
                "task": {"name": None, "status": "待命", "progress": 0},
                "stream": {"rtmp": False, "quality": None, "bitrate_mbps": None, "webrtc_delay_ms": None},
                "gimbal": "正常",
            })
        DEVICES[sn] = dev
    return DEVICES[sn]


def _push_alert(level: str, atype: str, sn: str, message: str, module: str) -> None:
    aid = f"DJI-{int(time.time() * 1000)}-{len(ALERTS) % 1000:03d}"
    ALERTS.appendleft({
        "alert_id": aid, "level": level, "type": atype, "device_id": sn,
        "module": module, "message": message, "time": _now(),
    })


def _push_log(category: str, sn: str | None, action: str, result: str = "正常", user: str = "DJI Cloud API") -> None:
    LOGS.appendleft({
        "log_id": f"DJILOG-{int(time.time() * 1000)}", "time": _now(),
        "category": category, "user": user, "device_id": sn,
        "action": action, "result": result,
    })


def handle_message(topic: str, payload: dict) -> None:
    """解析一条上行 MQTT 报文，更新设备/告警/日志快照。"""
    if not isinstance(payload, dict):
        return
    sn = _sn_from_topic(topic)
    if not sn:
        return
    method = str(payload.get("method") or "")
    data = payload.get("data") or {}
    if not isinstance(data, dict):
        data = {}

    with LOCK:
        if topic.endswith("/osd"):
            STATS["osd"] += 1
            LAST_SEEN[sn] = time.time()
            dev = _ensure_device(sn, "机场" if sn.startswith("DOCK") else "飞行器")
            dev["online"] = True
            dev["status"] = "正常"
            # 机场与飞行器 osd 字段随固件/机型有差异，宽松取多候选键
            battery = _pick(data, "battery", "battery_percent", "drone_battery", "battery_level")
            if battery is not None:
                dev["battery"] = _num(battery)
            signal = _pick(data, "signal_quality", "signal", "rssi", "wifi_signal")
            if signal is not None:
                dev["signal"] = _num(signal)
            alt = _pick(data, "height", "altitude", "altitude_m", "relative_height")
            if alt is not None:
                dev.setdefault("flight", {})["altitude_m"] = _num(alt)
            speed = _pick(data, "speed", "horizontal_speed", "speed_ms")
            if speed is not None:
                dev.setdefault("flight", {})["speed_ms"] = _num(speed)
            heading = _pick(data, "heading", "yaw", "course")
            if heading is not None:
                dev.setdefault("flight", {})["heading"] = _num(heading)
            mode_code = _pick(data, "mode_code")
            drc_state = _pick(data, "drc_state")
            drone_in_dock = _pick(data, "drone_in_dock")
            if mode_code is not None:
                dev["task_status"] = "远程调试态" if _num(mode_code) != 0 else ("待命" if _num(drc_state or 0) == 0 else "受控")
            if drone_in_dock is not None and dev.get("type") == "飞行器":
                dev["status"] = "在舱" if _num(drone_in_dock) == 1 else "离舱"
            fw = _pick(data, "firmware", "firmware_version")
            if fw:
                dev["firmware"] = str(fw)
            net = _pick(data, "network", "network_quality", "signal_quality")
            if net is not None:
                dev.setdefault("network", {})["uplink"] = "DJI 链路"

        elif topic.endswith("/state"):
            STATS["state"] += 1
            LAST_SEEN[sn] = time.time()
            dev = _ensure_device(sn, "机场" if sn.startswith("DOCK") else "飞行器")
            online = _pick(data, "online", "connected", "status")
            if isinstance(online, str):
                dev["online"] = online.lower() in ("online", "connected", "ok", "1")
            elif online is not None:
                dev["online"] = bool(_num(online, 0))
            dev["status"] = "在线" if dev["online"] else "离线"
            if not dev["online"]:
                dev.setdefault("network", {})["online"] = False
                _push_alert("紧急", "设备离线", sn, f"设备 {sn} 状态上报为离线", "12.设备管理")

        elif topic.endswith("/events"):
            STATS["events"] += 1
            LAST_SEEN[sn] = time.time()
            if method == "hms":
                STATS["hms"] += 1
                for item in data.get("list") or []:
                    if not isinstance(item, dict):
                        continue
                    code = str(item.get("code") or "")
                    level = HMS_LEVEL.get(_num(item.get("level"), 1), "重要")
                    text = HMS_TEXT.get(code) or HMS_TEXT.get(code.upper()) or f"HMS 告警码 {code}"
                    src = item.get("device_type") or sn
                    _push_alert(level, "HMS 健康告警", src, text, "2.2.2 态势感知 / 12.设备管理")
                    _push_log("系统日志", src, f"HMS 告警 {code}（level={item.get('level')}）", "异常")
                return
            if method == "fileupload_progress" and _num(data.get("percent")) == 100:
                _push_log("系统日志", sn, "设备日志文件上传完成", "成功")
                return
            if method.endswith("_progress"):
                status = _pick(data, "status", "output.status")
                _push_log("系统日志", sn, f"{method} 进度：{status}", "正常")

        elif topic.endswith("/services_reply"):
            STATS["reply"] += 1
            result = _pick(data, "result")
            if result is not None and _num(result, 0) != 0:
                _push_alert("重要", "指令执行失败", sn, f"{method} 返回错误码 {result}", "13.系统管理")
            _push_log("操作日志", sn, f"{method} 回包 result={result}", "成功" if _num(result, 0) == 0 else "失败")

        elif topic.startswith("sys/product/") and method == "update_topo":
            STATS["topo"] += 1
            gw_sn = data.get("device_secret") or sn
            for sub in data.get("sub_devices") or []:
                if not isinstance(sub, dict):
                    continue
                sub_sn = sub.get("sn")
                if not sub_sn:
                    continue
                dtype = "飞行器" if _num(sub.get("type"), 0) in (1, 2, 8, 9, 57, 58, 59, 60, 67, 91) else "遥控器"
                dev = _ensure_device(sub_sn, dtype)
                if dtype == "飞行器":
                    dev["dock"] = gw_sn
                    _ensure_device(gw_sn, "机场").setdefault("aircraft", [])
                    if sub_sn not in DEVICES[gw_sn]["aircraft"]:
                        DEVICES[gw_sn]["aircraft"].append(sub_sn)


def refresh_snapshot(tools_mod) -> None:
    """把实时快照原地同步到 tools 的三个列表，并做 osd 超时离线判定。"""
    try:
        import importer
        if importer.IMPORT_ACTIVE:
            return  # 用户已导入自有数据，优先保留导入数据
    except ImportError:
        pass
    timeout = int(os.environ.get("DJI_OSD_TIMEOUT_SEC", "90"))
    now = time.time()
    with LOCK:
        for sn, dev in DEVICES.items():
            last = LAST_SEEN.get(sn, 0)
            if last and now - last > timeout:
                online = False
                dev["online"] = False
                dev["status"] = "离线"
                dev.setdefault("network", {})["online"] = False
                dev["last_seen"] = datetime.fromtimestamp(last).strftime("%Y-%m-%d %H:%M:%S")
            else:
                online = True
            if online and sn not in ("",):
                pass
        tools_mod.DEVICES[:] = list(DEVICES.values())
        tools_mod.ALERTS[:] = list(ALERTS)
        tools_mod.OPERATION_LOGS[:] = list(LOGS)


def start(tools_mod) -> bool:
    """连接 152 Broker 并启动后台采集线程；失败返回 False（保持演示数据）。"""
    global _started, _tools
    if _started:
        return True
    host = os.environ.get("DJI_MQTT_HOST", "").strip()
    if not host:
        return False
    try:
        import paho.mqtt.client as mqtt
    except ImportError:
        print("[dji_adapter] 缺少 paho-mqtt，请先 pip install paho-mqtt；暂用演示数据")
        return False

    port = int(os.environ.get("DJI_MQTT_PORT", "1883"))
    user = os.environ.get("DJI_MQTT_USER") or None
    pwd = os.environ.get("DJI_MQTT_PASSWORD") or None
    load_hms_json(os.environ.get("DJI_HMS_JSON"))
    _tools = tools_mod

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"cloud-doctor-{int(time.time())}")

    def on_connect(c, u, flags, reason_code, props=None):
        if reason_code == 0:
            for t in TOPICS:
                c.subscribe(t, qos=1)
            print(f"[dji_adapter] 已连接 {host}:{port}，订阅 {len(TOPICS)} 类上行 Topic（只读）")
        else:
            print(f"[dji_adapter] 连接失败: {reason_code}")

    def on_message(c, u, msg):
        try:
            handle_message(msg.topic, json.loads(msg.payload.decode("utf-8")))
        except Exception as e:
            print(f"[dji_adapter] 报文解析失败 {msg.topic}: {e}")

    if user:
        client.username_pw_set(user, pwd)
    client.on_connect = on_connect
    client.on_message = on_message
    try:
        client.connect(host, port, keepalive=60)
        client.loop_start()
    except Exception as e:
        print(f"[dji_adapter] Broker 不可达 {host}:{port}: {e}；暂用演示数据")
        return False

    def loop():
        while True:
            time.sleep(3)
            refresh_snapshot(_tools)

    threading.Thread(target=loop, daemon=True, name="dji-snapshot").start()
    _started = True
    try:
        import importer
        if importer.IMPORT_ACTIVE:
            return True
    except ImportError:
        pass
    tools_mod.DATA_SOURCE = f"DJI 上云 API 2 实时数据（{host}:{port}，只读 MQTT 桥接）"
    return True


def status() -> dict:
    return {"started": _started, "stats": dict(STATS), "devices": len(DEVICES),
            "alerts": len(ALERTS), "logs": len(LOGS), "topics": TOPICS}


if __name__ == "__main__":
    print("DJI 只读采集器自检：python dji_adapter.py（需先设置 DJI_MQTT_HOST）")
    print("订阅 Topic：", *TOPICS, sep="\n  - ")
    print("当前状态：", json.dumps(status(), ensure_ascii=False))
