"""云巡诊断 · 低空设备异常诊断与告警归因 Agent 服务。"""
from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections import defaultdict, deque
from pathlib import Path

import uvicorn
from fastapi import Body, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import agent
import db
import importer
import settings
import tools

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
APP_VERSION = "1.0.0"

app = FastAPI(title="云巡诊断 · 低空设备异常诊断与告警归因 Agent", version=APP_VERSION)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
db.init_db()
tools.attach_dji_source()
importer.load_on_start(tools)


def _require_admin(x_admin_password: str | None) -> None:
    required = settings.admin_password()
    if required and x_admin_password != required:
        raise HTTPException(status_code=401, detail="需要管理员密码（请求头 X-Admin-Password）")


_rate_hits: dict[str, deque] = defaultdict(deque)
_rate_lock = threading.Lock()


def _rate_limit(request: Request) -> None:
    limit = settings.rate_limit_per_minute()
    if limit <= 0:
        return
    forwarded = request.headers.get("x-forwarded-for", "")
    ip = forwarded.split(",")[0].strip() if forwarded else (request.client.host if request.client else "unknown")
    now = time.time()
    with _rate_lock:
        queue = _rate_hits[ip]
        while queue and now - queue[0] > 60.0:
            queue.popleft()
        if len(queue) >= limit:
            raise HTTPException(status_code=429, detail="请求过于频繁，请稍后再试")
        queue.append(now)


class ChatRequest(BaseModel):
    question: str | None = None
    message: str | None = None
    history: list = []


class ConvChatRequest(BaseModel):
    question: str | None = None
    message: str | None = None


def _question_of(req) -> str:
    return (req.question if req.question is not None else req.message or "").strip()


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html",
                        headers={"Cache-Control": "no-store, no-cache, must-revalidate"})


@app.get("/favicon.ico")
def favicon():
    icon = STATIC_DIR / "favicon.svg"
    if icon.exists():
        return FileResponse(icon, media_type="image/svg+xml")
    return Response(status_code=204)


def _health_payload() -> dict:
    status = agent.current_status()
    return {
        "status": "ok", "version": APP_VERSION,
        "mode": status["mode"], "model": status["model"], "provider": status["provider"],
        "model_ready": status["mode"] == "llm",
        "tools": tools.tool_names(), "tool_specs": tools.TOOL_SPECS,
        "settings": settings.public_settings(),
    }


@app.get("/api/health")
def health():
    return _health_payload()


@app.get("/api/config")
def config():
    status = agent.current_status()
    return {"mode": status["mode"], "model": status["model"],
            "tools": tools.tool_names(), "source": tools.DATA_SOURCE}


@app.get("/api/tools")
def list_tools():
    return {"tools": tools.TOOL_SPECS}


@app.get("/api/dashboard")
def dashboard():
    return tools.dashboard()


@app.get("/api/import/status")
def import_status():
    st = importer.status()
    st["counts"] = {"devices": len(tools.DEVICES), "alerts": len(tools.ALERTS),
                    "logs": len(tools.OPERATION_LOGS)}
    st["source"] = tools.DATA_SOURCE
    return st


@app.get("/api/import/template/{kind}")
def import_template(kind: str, format: str = "csv"):
    if format == "json":
        return Response(json.dumps({kind: importer.JSON_TEMPLATE.get(kind, [])},
                                   ensure_ascii=False, indent=2),
                        media_type="application/json; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{kind}_template.json"'})
    text = importer.CSV_TEMPLATES.get(kind)
    if text is None:
        raise HTTPException(status_code=404, detail="未知模板类型")
    return Response("\ufeff" + text, media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{kind}_template.csv"'})


@app.post("/api/import")
def import_data(payload: dict = Body(...)):
    try:
        result = importer.apply(payload, tools)
        return result
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"导入失败：{e}")


@app.delete("/api/import")
def import_reset():
    return importer.reset(tools)


@app.get("/api/settings")
def get_settings():
    data = settings.public_settings()
    data["status"] = agent.current_status()
    return data


@app.post("/api/settings")
def save_settings(payload: dict = Body(...), x_admin_password: str | None = Header(default=None)):
    _require_admin(x_admin_password)
    try:
        public = settings.update_settings(payload)
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"ok": False, "message": str(exc)})
    return {"ok": True, "message": "设置已保存", "settings": public, "health": _health_payload()}


@app.post("/api/settings/test")
def test_settings(payload: dict | None = Body(default=None), x_admin_password: str | None = Header(default=None)):
    _require_admin(x_admin_password)
    payload = payload if isinstance(payload, dict) else {}
    draft = payload.get("llm") if isinstance(payload.get("llm"), dict) else payload
    return agent.test_llm(draft)


@app.post("/api/chat")
def chat(req: ChatRequest, request: Request):
    _rate_limit(request)
    question = _question_of(req)
    if not question:
        return JSONResponse(status_code=400, content={"answer": "请输入要诊断的问题", "logs": [], "diagnosis": None})
    return agent.run_agent(question, req.history)


@app.get("/api/conversations")
def conversations():
    return {"conversations": db.list_conversations()}


@app.post("/api/conversations")
def create_conversation():
    return db.new_conversation(uuid.uuid4().hex[:12])


@app.get("/api/conversations/{conv_id}")
def conversation_detail(conv_id: str):
    detail = db.get_conversation(conv_id)
    if not detail:
        return JSONResponse(status_code=404, content={"error": "会话不存在"})
    return detail


@app.delete("/api/conversations/{conv_id}")
def remove_conversation(conv_id: str):
    db.delete_conversation(conv_id)
    return {"ok": True}


def _sse(event: str, data) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"


@app.post("/api/conversations/{conv_id}/chat/stream")
def conversation_chat_stream(conv_id: str, req: ConvChatRequest, request: Request):
    _rate_limit(request)
    conv = db.get_conversation(conv_id)
    if not conv:
        return JSONResponse(status_code=404, content={"error": "会话不存在"})
    question = _question_of(req)
    if not question:
        return JSONResponse(status_code=400, content={"error": "问题不能为空"})
    history = [{"role": m["role"], "content": m["content"]} for m in conv["messages"]]

    def gen():
        yield _sse("start", {"conv_id": conv_id, "at": time.time()})
        try:
            result = agent.run_agent(question, history)
            db.add_message(conv_id, "user", question)
            db.add_message(conv_id, "assistant", result.get("answer", ""), result.get("logs", []))
            # 自动落库生成的诊断报告
            for log in result.get("logs", []):
                if log.get("tool") == "generate_diagnosis_report" and log.get("ok"):
                    r = log.get("result") or {}
                    if r.get("report_id") and r.get("markdown"):
                        db.save_report(r["report_id"], r["markdown"])
        except Exception as exc:
            print(f"[SSE] 处理失败：{exc}", flush=True)
            result = {"answer": f"服务处理失败：{exc}", "logs": [], "mode": agent.current_status()["mode"],
                      "engine": "error", "error": True, "diagnosis": None}
            yield _sse("log", {"step": 0, "tool": "internal", "label": "内部错误", "arguments": {},
                               "result": {"error": str(exc)}, "ok": False, "elapsed_ms": 0})
            yield _sse("delta", result["answer"])
            yield _sse("done", {"mode": result.get("mode"), "engine": "error", "error": True, "conv_id": conv_id})
            return

        for log in result.get("logs", []):
            yield _sse("log", log)
        text = result.get("answer") or ""
        for i in range(0, len(text), 6):
            yield _sse("delta", text[i : i + 6])
            time.sleep(0.01)
        yield _sse("done", {"mode": result.get("mode"), "engine": result.get("engine"),
                            "error": bool(result.get("error")), "conv_id": conv_id,
                            "diagnosis": result.get("diagnosis")})

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})


@app.get("/api/reports")
def reports(limit: int = 20):
    return {"reports": db.list_reports(max(1, min(limit, 100)))}


@app.get("/api/reports/{report_id}")
def report_detail(report_id: str):
    record = db.get_report(report_id)
    if not record:
        return JSONResponse(status_code=404, content={"error": "报告不存在"})
    return record


@app.get("/api/reports/{report_id}/download")
def download_report(report_id: str):
    record = db.get_report(report_id)
    if not record:
        return JSONResponse(status_code=404, content={"error": "报告不存在"})
    return Response(content=record["markdown"], media_type="text/markdown; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="diagnosis-{report_id}.md"'})


if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    status = agent.current_status()
    dash = tools.dashboard()
    print("=" * 62)
    print("  云巡诊断 · 低空设备异常诊断与告警归因 Agent")
    print(f"  浏览器打开: http://127.0.0.1:{port}")
    print(f"  模型模式: {'LLM · ' + str(status['model']) if status['mode'] == 'llm' else '演示模式（未配置模型 Key）'}")
    print(f"  态势数据: {dash['total_devices']} 台设备 / {dash['alert_count']} 条告警 / {dash['anomalous_devices']} 台异常")
    print("=" * 62)
    uvicorn.run(app, host=host, port=port)
