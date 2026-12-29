"""设备异常诊断与告警归因 Agent 主循环：Function Calling + prompt 降级 + 无 Key 演示模式。"""
from __future__ import annotations

import copy
import json
import re
import time

from openai import (
    APIConnectionError,
    APIStatusError,
    AuthenticationError,
    BadRequestError,
    NotFoundError,
    OpenAI,
    PermissionDeniedError,
    RateLimitError,
)

import settings
import tools

SYSTEM_PROMPT = """你是「云巡诊断」低空设备异常诊断与告警归因 Agent，服务于大疆无人机 + 机场的低空管理演示平台，用中文回答。

工作流程：
1. 用户询问设备状态、告警、异常或要求排查时，先调用 list_devices / get_alerts 掌握全局，再按需要调用 get_device_detail 和 query_operation_logs 取证。
2. 定位到异常后必须调用 diagnose_anomaly 做多源关联归因；只有归因完成后才调用 generate_diagnosis_report 生成报告/工单草稿。
3. 归因时要说明：根因、置信度、证据链（设备状态/告警/日志/推流链路）、影响范围、处置建议。特别留意「机场网络中断 → 飞行器图传弱 → 直播推流中断 → 任务超时」这类跨模块连锁关系。
4. 只引用工具真实返回的数据，不要编造设备编号、告警编号、电量或时间；区分「设备本身故障」与「预期安全动作」（如低电量自动返航）。
5. 回答用清晰的 Markdown，结尾给出可执行的处置步骤；不要输出 <think> 标签或原始 JSON。

字段口径：
- 态势感知与设备管理：机场任务状态/作业进度/告警信息、在线飞行器与遥控器、电量、信号质量、飞行参数
- 直播链路：大疆设备 → RTMP 推流 → 阿里云直播流 → SRS 转 WebRTC → 浏览器
- 系统管理：登录日志、操作日志、系统日志"""

DISPATCH_PROMPT = SYSTEM_PROMPT + """

当前模型不支持原生 tools，请改用 JSON 决策。每一步只输出一个严格 JSON 对象，不要输出 Markdown 代码块或额外文字：
- 调用工具：{"tool":"工具名","args":{...},"reason":"简短中文原因"}
- 回答用户：{"tool":"answer","answer":"完整中文回答（可用 Markdown）"}

可用工具：
- list_devices({"device_type":"飞行器/机场/遥控器","status":"在线/离线/异常"})
- get_device_detail({"device_id":"DOCK-03"})
- get_alerts({"level":"紧急/重要/提示","device_id":"","keyword":""})
- query_operation_logs({"device_id":"","category":"操作日志/系统日志/登录日志"})
- diagnose_anomaly({"device_id":""})
- generate_diagnosis_report({"device_id":""})"""


# ============ 客户端与错误 ============
def _make_client(cfg: dict) -> OpenAI:
    api_key = cfg.get("api_key") or ("local" if settings.is_local_url(cfg.get("base_url", "")) else "not-configured")
    return OpenAI(api_key=api_key, base_url=cfg.get("base_url") or None, timeout=120.0, max_retries=1)


def _friendly_error(exc: Exception) -> str:
    if isinstance(exc, AuthenticationError):
        return "API Key 无效或已过期，请在「模型设置」中检查密钥。"
    if isinstance(exc, PermissionDeniedError):
        return "当前账号没有调用该模型的权限，请检查模型名或账号权限。"
    if isinstance(exc, NotFoundError):
        return "模型或接口不存在，请检查模型名与 Base URL（通常以 /v1 结尾）。"
    if isinstance(exc, RateLimitError):
        return "模型服务限流或账户额度不足，请稍后重试或检查余额。"
    if isinstance(exc, APIConnectionError):
        return "无法连接模型服务，请检查 Base URL、网络或本地模型是否已启动。"
    if isinstance(exc, BadRequestError):
        text = str(exc)
        if "context" in text.lower() and "length" in text.lower():
            return "对话上下文过长，请新建对话或缩短描述后重试。"
        return "模型服务拒绝了本次请求，请检查模型名、参数或是否支持工具调用。"
    if isinstance(exc, APIStatusError):
        return f"模型服务返回错误（HTTP {exc.status_code}），请稍后重试。"
    return f"模型调用失败：{type(exc).__name__}: {str(exc)[:220]}"


def _looks_like_tools_unsupported(exc: BadRequestError) -> bool:
    text = str(exc).lower()
    return any(word in text for word in ("tool", "function", "tool_choice"))


def test_llm(override: dict | None = None) -> dict:
    cfg = settings.effective_llm(override)
    if not settings.is_llm_ready(cfg):
        return {"ok": False, "message": "请先填写 API Key（Ollama / 本机 MLX 模型可留空）以及 Base URL、模型名"}
    t0 = time.time()
    try:
        client = _make_client(cfg)
        resp = client.chat.completions.create(
            model=cfg["model"],
            messages=[{"role": "user", "content": "请只回复：连接成功"}],
            max_tokens=32, temperature=0,
        )
        content = (resp.choices[0].message.content or "").strip()
        return {"ok": True, "message": f"连接成功：{content[:60] or '模型已响应'}",
                "model": cfg["model"], "latency_ms": round((time.time() - t0) * 1000)}
    except Exception as exc:
        return {"ok": False, "message": _friendly_error(exc), "model": cfg.get("model"),
                "latency_ms": round((time.time() - t0) * 1000)}


def current_status() -> dict:
    cfg = settings.get_settings()["llm"]
    ready = settings.is_llm_ready(cfg)
    return {"mode": "llm" if ready else "demo", "model": cfg.get("model") if ready else None,
            "provider": cfg.get("provider")}


# ============ 工具调用 ============
def _call_tool(name: str, arguments: dict, ctx: tools.RunContext, step: int) -> dict:
    t0 = time.time()
    try:
        result = tools.execute(name, arguments, ctx)
        ok = not (isinstance(result, dict) and (result.get("ok") is False or "error" in result))
    except Exception as exc:
        result, ok = {"error": str(exc)}, False
    log = {
        "step": step, "tool": name, "label": tools.TOOL_LABELS.get(name, name),
        "arguments": arguments, "result": result, "ok": ok,
        "elapsed_ms": round((time.time() - t0) * 1000),
    }
    ctx.logs.append(log)
    return log


def _history_messages(history: list | None) -> list[dict]:
    out = []
    for item in (history or [])[-10:]:
        if not isinstance(item, dict):
            continue
        role, content = item.get("role"), item.get("content")
        if role in ("user", "assistant") and isinstance(content, str) and content.strip():
            out.append({"role": role, "content": content})
    return out


def _with_diagnosis(result: dict, ctx: tools.RunContext) -> dict:
    result.setdefault("logs", ctx.logs)
    result["diagnosis"] = (ctx.last_diagnosis or {}).get("diagnoses")
    return result


# ============ LLM：原生 Function Calling ============
def _run_native(question: str, history: list | None, cfg: dict, ctx: tools.RunContext) -> dict:
    client = _make_client(cfg)
    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(_history_messages(history))
    messages.append({"role": "user", "content": question})
    step = 1
    for _round in range(8):
        resp = client.chat.completions.create(
            model=cfg["model"], messages=messages,
            tools=tools.TOOL_SPECS, tool_choice="auto",
            temperature=cfg.get("temperature", 0.2),
        )
        msg = resp.choices[0].message
        calls = msg.tool_calls or []
        messages.append(msg)
        if not calls:
            content = (msg.content or "").strip()
            return {"answer": content or "（模型没有返回内容，请换个问法或检查模型是否支持工具调用）",
                    "logs": ctx.logs, "mode": "llm", "engine": "function_calling"}
        for call in calls:
            name = call.function.name
            raw_args = call.function.arguments or "{}"
            try:
                args = json.loads(raw_args) if raw_args.strip() else {}
            except (TypeError, ValueError):
                args = {}
            if not isinstance(args, dict):
                args = {}
            log = _call_tool(name, args, ctx, step)
            step += 1
            messages.append({"role": "tool", "tool_call_id": call.id,
                             "content": json.dumps(log["result"], ensure_ascii=False, default=str)})
    return {"answer": "已达到最大工具调用轮次（8 轮），请把问题拆小一些后再试。",
            "logs": ctx.logs, "mode": "llm", "engine": "function_calling"}


# ============ LLM：不支持 tools 时的 JSON prompt 降级 ============
def _parse_json_object(raw: str) -> dict | None:
    text = re.sub(r"<think>.*?</think>", "", raw or "", flags=re.S).strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.I | re.S).strip()
    try:
        value = json.loads(text)
        return value if isinstance(value, dict) else None
    except ValueError:
        pass
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end > start:
        try:
            value = json.loads(text[start : end + 1])
            return value if isinstance(value, dict) else None
        except ValueError:
            pass
    return None


def _run_prompt_fallback(question: str, history: list | None, cfg: dict, ctx: tools.RunContext) -> dict:
    client = _make_client(cfg)
    messages = [{"role": "system", "content": DISPATCH_PROMPT}]
    messages.extend(_history_messages(history))
    messages.append({"role": "user", "content": question})
    step = 1
    for _round in range(8):
        resp = client.chat.completions.create(
            model=cfg["model"], messages=messages,
            temperature=cfg.get("temperature", 0.2), max_tokens=512,
        )
        raw = resp.choices[0].message.content or ""
        decision = _parse_json_object(raw)
        if not decision:
            return {"answer": "模型未按 JSON 格式返回决策，请换用支持工具调用的模型或重试。",
                    "logs": ctx.logs, "mode": "llm", "engine": "prompt_fallback"}
        tool = decision.get("tool")
        if tool == "answer" or not tool:
            return {"answer": str(decision.get("answer") or "").strip() or raw.strip(),
                    "logs": ctx.logs, "mode": "llm", "engine": "prompt_fallback"}
        args = decision.get("args") or {}
        if not isinstance(args, dict):
            args = {}
        log = _call_tool(tool, args, ctx, step)
        step += 1
        messages.append({"role": "assistant", "content": json.dumps(decision, ensure_ascii=False)})
        messages.append({"role": "user", "content": "工具结果：" + json.dumps(log["result"], ensure_ascii=False, default=str)[:4000]
                         + "\n请输出下一步 JSON 决策。"})
    return {"answer": "已达到最大决策轮次（8 轮），请把问题拆小一些后再试。",
            "logs": ctx.logs, "mode": "llm", "engine": "prompt_fallback"}


# ============ 无 Key 演示模式：规则解析 + 多源归因 ============
_DEVICE_ID_RE = re.compile(r"\b(?:DOCK|RC|D)[-－]?\d{1,3}\b", re.I)


def _extract_device_id(text: str) -> str | None:
    m = _DEVICE_ID_RE.search(text)
    if m:
        return m.group(0).upper().replace("－", "-")
    # 按设备名称匹配
    for d in tools.DEVICES:
        if d["name"] in text:
            return d["device_id"]
    return None


def _parse_demo(text: str) -> dict:
    text = text.strip()
    did = _extract_device_id(text)
    return {
        "device_id": did,
        "wants_report": any(w in text for w in ("报告", "导出", "工单草稿", "汇总", "生成文档")),
        "wants_diagnose": any(w in text for w in ("诊断", "归因", "原因", "为什么", "怎么回事", "故障", "排查", "异常原因", "定位")),
        "wants_detail": any(w in text for w in ("详情", "参数", "状态", "电量", "信号", "固件", "云台", "详情")),
        "wants_logs": any(w in text for w in ("日志", "操作记录", "登录记录", "谁操作")),
        "wants_alerts": any(w in text for w in ("告警", "预警", "报警")),
        "wants_devices": any(w in text for w in ("设备", "在线", "列表", "总览", "机场", "飞行器", "遥控器")),
        "level": next((lv for lv in ("紧急", "重要", "提示") if lv in text), None),
    }


def _diagnosis_lines(r: dict) -> list[str]:
    lines = [f"#### {r['name']}（{r['device_id']}）· {r['category']}",
             f"- **根因**：{r['root_cause']}",
             f"- **置信度**：{r['confidence']}"]
    if r.get("contributing_causes"):
        lines.append(f"- **伴随因素**：{'、'.join(r['contributing_causes'])}")
    lines.append(f"- **关联告警**：{', '.join(r['related_alerts']) or '无'}")
    lines.append("- **证据链**：")
    for e in r["evidence"][:8]:
        lines.append(f"  - {e}")
    lines.append("- **处置建议**：")
    for i, action in enumerate(r["actions"], 1):
        lines.append(f"  {i}. {action}")
    return lines


def _demo_mode(question: str) -> dict:
    ctx = tools.RunContext()
    p = _parse_demo(question)
    step = 1

    def run(name: str, args: dict | None = None) -> dict:
        nonlocal step
        log = _call_tool(name, args or {}, ctx, step)
        step += 1
        return log

    def base(answer: str) -> dict:
        return {"answer": answer, "logs": ctx.logs, "mode": "demo", "engine": "demo",
                "diagnosis": (ctx.last_diagnosis or {}).get("diagnoses")}

    lines: list[str] = []

    if p["wants_report"]:
        run("diagnose_anomaly", {"device_id": p["device_id"] or ""})
        rep = run("generate_diagnosis_report", {"device_id": p["device_id"] or ""})
        lines.append("### 📄 诊断报告已生成")
        lines.append(f"- 报告编号：`{rep['result'].get('report_id')}`")
        lines.append(f"- 异常设备数：{rep['result'].get('anomaly_count')}")
        lines.append("")
        lines.append(rep["result"].get("markdown", ""))
        return base("\n".join(lines))

    # 指定设备且没有明确的列表/日志/告警意图 → 直接归因
    auto_diagnose = p["wants_diagnose"] or (p["device_id"] and not (p["wants_devices"] or p["wants_logs"] or p["wants_alerts"]))
    if auto_diagnose:
        dlog = run("diagnose_anomaly", {"device_id": p["device_id"] or ""})
        diag = dlog["result"]
        items = [r for r in diag.get("diagnoses", []) if r.get("has_anomaly")]
        if items:
            lines.append(f"### 🔍 归因结论（共 {len(items)} 台异常设备）")
            lines.append("")
            for r in items:
                lines.extend(_diagnosis_lines(r))
                lines.append("")
        else:
            lines.append("### ✅ 归因结果：未发现异常")
            lines.append("- 当前设备与告警均正常。")
        src_note = ("数据为按概要设计字段构造的示例数据" if tools.DATA_SOURCE.startswith("演示数据")
                    else f"数据来自 {tools.DATA_SOURCE}")
        lines.append("> ℹ️ 当前为**演示模式**（规则解析），" + src_note + "；"
                     "在右上角「模型设置」接入大模型后可理解更自由的描述。")
        return base("\n".join(lines))

    # 组合查询
    if p["wants_devices"] or (not p["wants_alerts"] and not p["wants_logs"] and not p["wants_detail"]):
        res = run("list_devices", {"device_type": None, "status": None})["result"]
        lines.append(f"### 📡 设备总览（{res['online_count']}/{res['total']} 在线，{res['anomalous_count']} 台异常）")
        lines.append("| 设备 | 类型 | 状态 | 关键指标 |")
        lines.append("|---|---|---|---|")
        for d in res["devices"]:
            extra = ""
            if "battery" in d:
                extra = f"电量 {d['battery']}% · 信号 {d['signal']}dBm"
            elif "network" in d:
                extra = f"网络 {'在线' if d['network']['online'] else '中断'}"
            else:
                extra = f"电量 {d.get('battery')}%"
            lines.append(f"| {d['device_id']} {d['name']} | {d['type']} | {d['status']} | {extra} |")
        lines.append("")

    if p["wants_detail"] and p["device_id"]:
        dlog = run("get_device_detail", {"device_id": p["device_id"]})
        lines.append("### 🖥️ 设备详情")
        lines.append(dlog["result"].get("text") or dlog["result"].get("error", ""))
        lines.append("")

    if p["wants_alerts"]:
        alog = run("get_alerts", {"level": p["level"], "device_id": p["device_id"]})
        res = alog["result"]
        lines.append(f"### ⚠️ 告警列表（{res['total']} 条，紧急 {res['by_level']['紧急']} / 重要 {res['by_level']['重要']} / 提示 {res['by_level']['提示']}）")
        for a in res["alerts"]:
            lines.append(f"- **[{a['level']}] {a['alert_id']}** {a['type']} · {a['device_id']}：{a['message']}（{a['time']}）")
        lines.append("")

    if p["wants_logs"]:
        llog = run("query_operation_logs", {"device_id": p["device_id"], "category": None})
        lines.append(f"### 📜 操作与系统日志（{llog['result']['total']} 条）")
        for lg in llog["result"]["logs"]:
            lines.append(f"- `{lg['time']}` [{lg['category']}] {lg['user']} · {lg.get('device_id') or '系统'}：{lg['action']} → {lg['result']}")
        lines.append("")

    _sample = tools.DATA_SOURCE.startswith("演示数据")
    _did = "DOCK-03" if _sample else (tools.DEVICES[0]["device_id"] if tools.DEVICES else "设备")
    lines.append(f"> ℹ️ 当前为**演示模式**（规则解析）。试试「诊断 {_did}」「生成诊断报告」。")
    return base("\n".join(lines))


# ============ 对外入口 ============
def run_agent(question: str, history: list | None = None) -> dict:
    question = (question or "").strip()
    if not question:
        return {"answer": "请输入要诊断的设备编号或问题，例如「诊断 DOCK-03」。", "logs": [],
                "mode": current_status()["mode"], "engine": "none", "diagnosis": None}
    cfg = settings.get_settings()["llm"]
    if not settings.is_llm_ready(cfg):
        return _demo_mode(question)
    ctx = tools.RunContext()
    try:
        try:
            result = _run_native(question, history, cfg, ctx)
        except BadRequestError as exc:
            if _looks_like_tools_unsupported(exc) and not ctx.logs:
                print("[Agent] 模型不支持原生 tools，降级为 JSON prompt 决策", flush=True)
                result = _run_prompt_fallback(question, history, cfg, ctx)
            else:
                raise
        return _with_diagnosis(result, ctx)
    except Exception as exc:
        print(f"[Agent] 模型调用失败：{type(exc).__name__}: {exc}", flush=True)
        return {
            "answer": f"### ⚠️ 模型调用失败\n{_friendly_error(exc)}\n\n"
                      "请点击右上角「模型设置」检查服务商、Base URL、模型名和 API Key；"
                      "也可以先清空 Key 使用演示模式。",
            "logs": ctx.logs, "mode": "llm", "engine": "error", "error": True,
            "diagnosis": (ctx.last_diagnosis or {}).get("diagnoses"),
        }
