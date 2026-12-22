"""Themed console dashboard data, backed by the existing request traces."""

from datetime import date, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse

from console_auth import require_auth
from console_history import history, trace_seconds
from logger import stats
from metrics_store import MAX_CALL_RECORDS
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
def records(
    limit: Annotated[int | None, Query(ge=1, le=MAX_CALL_RECORDS)] = None,
    offset: Annotated[int, Query(ge=0, le=MAX_CALL_RECORDS)] = 0,
    group: Literal["all", "ok", "err", "cancel"] = "all",
    model: Annotated[str, Query(max_length=512)] = "",
    search: Annotated[str, Query(max_length=512)] = "",
):
    store = history.store
    version, rows = store.recent_records_snapshot() if store else (0, [])
    ok_count = err_count = 0
    for row in rows:
        # Legacy entries without a group were counted as successful by record_call.
        outcome = row.setdefault("group", "ok")
        ok_count += outcome == "ok"
        err_count += outcome == "err"

    def mean(field):
        values = [row[field] for row in rows if isinstance(row.get(field), (int, float))]
        return sum(values) / len(values) if values else None
    term = search.strip().lower()
    matching = [row for row in rows
                if (group == "all" or row["group"] == group) and (not model or row.get("model") == model)
                and (not term or term in f"{row.get('model', '')} {row.get('trace_id', '')}".lower())]
    models = sorted({name for row in rows if isinstance(name := row.get("model"), str) and name})
    page_size = limit or MAX_CALL_RECORDS
    payload = {"records": matching[offset:offset + page_size], "version": version,
               "total": len(rows), "ok_count": ok_count, "err_count": err_count,
               "avg_ttft": mean("ttft"), "avg_tps": mean("tps"), "avg_cache_pct": mean("cache_pct")}
    if limit is not None or offset or group != "all" or model or term:
        payload.update(filtered_total=len(matching), models=models, limit=page_size, offset=offset,
                       has_more=offset + page_size < len(matching))
    return JSONResponse(payload, headers=NO_STORE)


@router.get("/api/stats/model/{model_name:path}")
def model_stats(model_name: str, range: Literal["today", "7d", "all"] = "today"):
    store = history.store
    if not store or not store.available:
        raise HTTPException(503, "历史记录存储暂不可用。")
    payload = store.get_overview_stats(range, model=model_name)
    earliest = (date.today() - timedelta(days=6 if range == "7d" else 0)).isoformat()
    recent = [row for row in store.load_recent_records() if row.get("model") == model_name
              and (range == "all" or str(row.get("full_time") or "")[:10] >= earliest)]
    return JSONResponse({**payload, "recent": recent[:30]}, headers=NO_STORE)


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
