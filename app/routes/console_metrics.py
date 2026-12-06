"""Themed console dashboard data, backed by the existing request traces."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse

from console_auth import require_auth
from console_history import history, trace_seconds
from logger import stats
from request_tracking import console_request_actions, request_registry
from resumable import resumable_store

router = APIRouter(dependencies=[Depends(require_auth)])
NO_STORE = {"Cache-Control": "no-store"}


@router.get("/api/console/overview")
def overview(range: Literal["today", "7d", "all"] = "today"):
    current = stats.get_json_stats()
    store = history.store
    available = store is not None and store.available
    payload = (store.get_overview_stats(range, uptime=current["uptime"]) if available else current)
    return JSONResponse({**payload, "records_version": store.records_version() if available else 0,
                         "storage_available": available, "dropped": history.dropped,
                         "requests": request_registry.summary()}, headers=NO_STORE)


@router.get("/api/records")
def records():
    store = history.store
    version, rows = store.recent_records_snapshot() if store else (0, [])
    ok_count = err_count = 0
    for row in rows:
        # Legacy entries without a group were counted as successful by record_call.
        group = row.setdefault("group", "ok")
        ok_count += group == "ok"
        err_count += group == "err"

    def mean(field):
        values = [row[field] for row in rows if isinstance(row.get(field), (int, float))]
        return sum(values) / len(values) if values else None
    return JSONResponse({"records": rows, "version": version,
                         "total": len(rows), "ok_count": ok_count,
                         "err_count": err_count,
                         "avg_ttft": mean("ttft"), "avg_tps": mean("tps"), "avg_cache_pct": mean("cache_pct")},
                        headers=NO_STORE)


@router.post("/api/records/clear")
def clear_records():
    store = history.store
    if not store or not store.available:
        raise HTTPException(503, "历史记录存储暂不可用。")
    history.clear_records()
    return JSONResponse({"ok": True}, headers=NO_STORE)


@router.get("/api/live")
def live():
    page = request_registry.list(status="active", limit=20, recent_seconds=15)
    active = []
    for row in page["items"]:
        timings = row["timings"]
        first = trace_seconds(timings, "first_reply")
        reasoning = trace_seconds(timings, "first_reasoning")
        text = trace_seconds(timings, "first_content")
        phases = {"retry_wait": "retrying", "thinking": "thinking", "streaming": "streaming",
                  "delivery": "finishing", "cancelling": "finishing"}
        reason = next(iter(row["finish_reasons"]), "")
        status = {"succeeded": "trunc" if reason.lower() in ("length", "max_tokens") else "ok",
                  "error": "error", "cancelled": "cancelled"}.get(row["status"], "running")
        active.append({
            "req_id": row["id"], "model": row["model"], "phase": phases.get(row["phase"], "connecting"),
            "is_stream": row["stream"], "chars": row["content_chars"], "retries": row["retries"],
            "finished": not row["active"], "status": status, "finish_reason": reason,
            "note": row["last_error"] if status == "error" or row["phase"] == "retry_wait" else None,
            **console_request_actions(row),
            "conn_sec": first, "think_sec": max(0, (text if text is not None else row["duration_ms"] / 1000)
                                                 - reasoning) if reasoning is not None else None,
            "cred_label": {"express": "Express", "cookie": "Cookie"}.get(row["channel"], "等待分配"),
            "project_id": row.get("project_id"),
        })
    return JSONResponse({"active": active, "summary": page["summary"]}, headers=NO_STORE)


@router.post("/api/live/{trace_id}/abort")
async def abort_live(trace_id: str):
    trace = request_registry.get(trace_id)
    if trace is None or not await resumable_store.stop_for_console(trace):
        raise HTTPException(409, "请求已结束，或不是可以中止的续传任务。")
    return JSONResponse({"ok": True}, headers=NO_STORE)


@router.post("/api/live/{trace_id}/retry")
async def retry_live(trace_id: str):
    trace = request_registry.get(trace_id)
    if trace is None or not trace.expedite_retry():
        raise HTTPException(409, "当前没有可提前结束的本地退避。")
    return JSONResponse({"ok": True}, headers=NO_STORE)
