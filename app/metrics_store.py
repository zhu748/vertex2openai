"""Persistent console metrics adapted from the upstream console."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from datetime import date, timedelta
from typing import Sequence, Any, Dict, List, Optional

from logger import log

MAX_CALL_RECORDS = 500


def _local_day_str(ts: Optional[float] = None) -> str:
    return time.strftime("%Y-%m-%d", time.localtime(ts if ts is not None else time.time()))


class MetricsStore:
    """SQLite 按日聚合与最近 500 条调用摘要，沿用上游数据库格式。"""

    def __init__(self, db_path: str):
        self._lock = threading.RLock()
        self._db_path = db_path
        self._conn: Optional[sqlite3.Connection] = None
        self._init_db()

    @property
    def available(self) -> bool:
        return self._conn is not None

    def records_version(self) -> int:
        with self._lock:
            if self._conn is None:
                return 0
            return self._conn.execute("SELECT COALESCE(MAX(id), 0) FROM call_records").fetchone()[0]

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    pass
                self._conn = None

    def _init_db(self) -> None:
        conn = None
        try:
            parent = os.path.dirname(self._db_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = sqlite3.connect(self._db_path, timeout=5.0, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS daily_model_stats (
                    day TEXT NOT NULL,
                    model TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    req_total INTEGER NOT NULL DEFAULT 0,
                    req_ok INTEGER NOT NULL DEFAULT 0,
                    req_err INTEGER NOT NULL DEFAULT 0,
                    retries INTEGER NOT NULL DEFAULT 0,
                    prompt_tk INTEGER NOT NULL DEFAULT 0,
                    cached_tk INTEGER NOT NULL DEFAULT 0,
                    thought_tk INTEGER NOT NULL DEFAULT 0,
                    output_tk INTEGER NOT NULL DEFAULT 0,
                    ttft_sum REAL NOT NULL DEFAULT 0.0,
                    ttft_cnt INTEGER NOT NULL DEFAULT 0,
                    tps_sum REAL NOT NULL DEFAULT 0.0,
                    tps_cnt INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (day, model, channel)
                );

                CREATE TABLE IF NOT EXISTS credential_usage (
                    target TEXT PRIMARY KEY,
                    calls INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS credential_outcomes (
                    target TEXT PRIMARY KEY,
                    ok INTEGER NOT NULL,
                    err INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS call_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at REAL NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_call_records_created ON call_records(created_at DESC);
                """
            )
            conn.commit()
            try:
                os.chmod(self._db_path, 0o600)
            except OSError:
                pass
            self._conn = conn
        except (OSError, sqlite3.Error) as e:
            if conn is not None:
                conn.close()
            self._conn = None
            log.warn(f"[统计持久化] SQLite 初始化失败（降级为纯内存统计）：{e}")

    def record_call(
        self,
        entry: Dict[str, Any],
        *,
        channel: str = "express",
        created_at: Optional[float] = None,
        credential: str = "",
    ) -> Optional[int]:
        """写入一条调用记录并同步更新 daily_model_stats，返回持久化记录 ID。"""
        ts = float(created_at if created_at is not None else time.time())
        day = _local_day_str(ts)
        ch = channel if channel in ("express", "cookie") else "unknown"
        model = str(entry.get("model") or "unknown").strip() or "unknown"
        group = str(entry.get("group") or "ok")
        retries = max(0, int(entry.get("retries") or 0))

        p_tk = max(0, int(entry.get("p_tk") or 0))
        cached_tk = max(0, min(p_tk, int(entry.get("cached_tk") or 0))) if p_tk > 0 else max(0, int(entry.get("cached_tk") or 0))
        th_tk = max(0, int(entry.get("th_tk") or 0))
        out_tk = max(0, int(entry.get("out_tk") or 0))

        ttft_val = entry.get("ttft")
        ttft_add = float(ttft_val) if (group == "ok" and isinstance(ttft_val, (int, float)) and ttft_val > 0) else 0.0
        ttft_cnt = 1 if ttft_add > 0 else 0

        tps_val = entry.get("tps")
        tps_add = float(tps_val) if (group == "ok" and isinstance(tps_val, (int, float)) and tps_val > 0) else 0.0
        tps_cnt = 1 if tps_add > 0 else 0

        req_ok = 1 if group == "ok" else 0
        req_err = 1 if group == "err" else 0
        req_total = req_ok + req_err  # cancel (499) 不计入成败总账

        with self._lock:
            if self._conn is None:
                return None
            try:
                cur = self._conn.execute(
                    "INSERT INTO call_records (created_at, payload_json) VALUES (?, ?)",
                    (ts, json.dumps(entry, ensure_ascii=False)),
                )
                row_id = int(cur.lastrowid or 0)
                self._conn.execute(
                    "DELETE FROM call_records WHERE id <= "
                    "(SELECT id FROM call_records ORDER BY id DESC LIMIT 1 OFFSET ?)",
                    (MAX_CALL_RECORDS,),
                )
                if req_total > 0 or retries > 0:
                    self._conn.execute(
                        """
                        INSERT INTO daily_model_stats (
                            day, model, channel,
                            req_total, req_ok, req_err, retries,
                            prompt_tk, cached_tk, thought_tk, output_tk,
                            ttft_sum, ttft_cnt, tps_sum, tps_cnt
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(day, model, channel) DO UPDATE SET
                            req_total  = req_total  + excluded.req_total,
                            req_ok     = req_ok     + excluded.req_ok,
                            req_err    = req_err    + excluded.req_err,
                            retries    = retries    + excluded.retries,
                            prompt_tk  = prompt_tk  + excluded.prompt_tk,
                            cached_tk  = cached_tk  + excluded.cached_tk,
                            thought_tk = thought_tk + excluded.thought_tk,
                            output_tk  = output_tk  + excluded.output_tk,
                            ttft_sum   = ttft_sum   + excluded.ttft_sum,
                            ttft_cnt   = ttft_cnt   + excluded.ttft_cnt,
                            tps_sum    = tps_sum    + excluded.tps_sum,
                            tps_cnt    = tps_cnt    + excluded.tps_cnt
                        """,
                        (
                            day, model, ch,
                            req_total, req_ok, req_err, retries,
                            p_tk, cached_tk, th_tk, out_tk,
                            ttft_add, ttft_cnt, tps_add, tps_cnt,
                        ),
                    )
                if credential:
                    self._conn.execute(
                        "INSERT INTO credential_usage (target, calls) VALUES (?, 1) "
                        "ON CONFLICT(target) DO UPDATE SET calls = calls + 1", (credential,),
                    )
                    self._conn.execute(
                        "INSERT INTO credential_outcomes (target, ok, err) VALUES (?, ?, ?) "
                        "ON CONFLICT(target) DO UPDATE SET ok = ok + excluded.ok, err = err + excluded.err",
                        (credential, req_ok, req_err),
                    )
                self._conn.commit()
                return row_id
            except (ValueError, sqlite3.Error) as e:
                self._conn.rollback()
                log.warn(f"[统计持久化] 写入调用统计失败：{e}")
                return None

    def credential_counts(self, targets: list[str]) -> dict[str, int]:
        return {target: row["calls"] for target, row in self.credential_stats(targets).items()}

    def credential_stats(self, targets: list[str]) -> dict[str, dict[str, int]]:
        with self._lock:
            if not self._conn or not targets:
                return {}
            counts = {}
            for offset in range(0, len(targets), 256):
                batch = targets[offset:offset + 256]
                placeholders = ",".join("?" for _ in batch)
                for target, calls, ok, err in self._conn.execute(
                        "SELECT u.target, u.calls, COALESCE(o.ok, 0), COALESCE(o.err, 0) "
                        "FROM credential_usage u LEFT JOIN credential_outcomes o ON o.target = u.target "
                        f"WHERE u.target IN ({placeholders})", batch):
                    counts[target] = {"calls": calls, "ok": ok, "err": err}
            return counts

    def load_recent_records(self, limit: int = MAX_CALL_RECORDS) -> List[Dict[str, Any]]:
        return self.recent_records_snapshot(limit)[1]

    def recent_records_snapshot(self, limit: int = MAX_CALL_RECORDS) -> tuple[int, List[Dict[str, Any]]]:
        """Return the physical head and decoded records from the same completed SELECT."""
        with self._lock:
            if self._conn is None:
                return 0, []
            try:
                rows = self._conn.execute(
                    "SELECT id, payload_json FROM call_records ORDER BY id DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
                version = int(rows[0]["id"]) if rows else 0
                out: List[Dict[str, Any]] = []
                # Finish the SQLite snapshot before decoding, but drop each
                # encoded payload as its public summary takes its place.
                rows.reverse()
                while rows:
                    r = rows.pop()
                    try:
                        item = json.loads(r["payload_json"])
                        if isinstance(item, dict):
                            item["id"] = int(r["id"])
                            out.append(item)
                    except (ValueError, TypeError, RecursionError):
                        # The physical head still advances past a corrupt summary.
                        continue
                return version, out
            except sqlite3.Error as exc:
                log.warn(f"[历史统计] 读取调用记录失败：{type(exc).__name__}")
                return 0, []

    def clear_call_records(self) -> None:
        with self._lock:
            if self._conn is None:
                return
            try:
                self._conn.execute("DELETE FROM call_records")
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise

    # ---------- 概览聚合查询（today / 7d / all + 7 天趋势 + 分模型统计） ----------

    def get_overview_stats(
        self,
        range_key: str = "all",
        *,
        uptime: float = 0.0,
        model: str | None = None,
    ) -> Dict[str, Any]:
        rk = range_key if range_key in ("today", "7d", "all") else "all"
        today_d = date.today()
        week_start_s = (today_d - timedelta(days=6)).isoformat()
        where_sql, params = _range_filter(rk, today_d)
        if model is not None:
            where_sql = f"{where_sql} AND model = ?" if where_sql else "WHERE model = ?"
            params = (*params, model)

        totals = _EmptyTotals()
        models_out: List[Dict[str, Any]] = []
        day_totals: Dict[str, int] = {}
        with self._lock:
            if self._conn is not None:
                try:
                    rows = self._conn.execute(
                        f"""
                        SELECT
                            model, channel,
                            SUM(req_total)  AS req_total,
                            SUM(req_ok)     AS req_ok,
                            SUM(req_err)    AS req_err,
                            SUM(retries)    AS retries,
                            SUM(prompt_tk)  AS prompt_tk,
                            SUM(cached_tk)  AS cached_tk,
                            SUM(thought_tk) AS thought_tk,
                            SUM(output_tk)  AS output_tk,
                            SUM(ttft_sum)   AS ttft_sum,
                            SUM(ttft_cnt)   AS ttft_cnt,
                            SUM(tps_sum)    AS tps_sum,
                            SUM(tps_cnt)    AS tps_cnt
                        FROM daily_model_stats
                        {where_sql}
                        GROUP BY model, channel
                        """,
                        params,
                    ).fetchall()
                    totals, models_out = _aggregate_model_rows(rows)
                    # 近 7 天每日请求总量（固定 7 天连续数组）
                    model_clause = " AND model = ?" if model is not None else ""
                    sp_params = (week_start_s,) if model is None else (week_start_s, model)
                    sp_rows = self._conn.execute(
                        "SELECT day, SUM(req_total) AS total FROM daily_model_stats "
                        f"WHERE day >= ?{model_clause} GROUP BY day",
                        sp_params,
                    ).fetchall()
                    day_totals = {str(r["day"]): int(r["total"] or 0) for r in sp_rows}
                except Exception as e:
                    log.warn(f"[统计持久化] 查询概览统计失败：{e}")

        completion_tk = totals.thought_tk + totals.output_tk
        return {
            "range": rk,
            "uptime": round(float(uptime), 2),
            "total": totals.total,
            "success": totals.ok,
            "error": totals.err,
            "retries": totals.retries,
            "prompt_tokens": totals.prompt_tk,
            "cached_tokens": totals.cached_tk,
            "thought_tokens": totals.thought_tk,
            "output_tokens": totals.output_tk,
            "completion_tokens": completion_tk,
            "express_requests": totals.express_req,
            "cookie_requests": totals.cookie_req,
            "sparkline_7d": _sparkline_7d(day_totals, today_d),
            "models": models_out,
        }


class _EmptyTotals:
    """聚合行的累加器；行数为零时各项保持 0。"""

    def __init__(self) -> None:
        self.total = self.ok = self.err = self.retries = 0
        self.prompt_tk = self.cached_tk = self.thought_tk = self.output_tk = 0
        self.express_req = self.cookie_req = 0


def _range_filter(range_key: str, today_d: date) -> tuple[str, tuple]:
    """把 today / 7d / all 翻译成 SQL WHERE 片段与参数。"""
    if range_key == "today":
        return "WHERE day = ?", (today_d.isoformat(),)
    if range_key == "7d":
        return "WHERE day >= ?", ((today_d - timedelta(days=6)).isoformat(),)
    return "", ()


def _aggregate_model_rows(rows: Sequence[Any]) -> tuple[_EmptyTotals, List[Dict[str, Any]]]:
    """把 (model, channel) 聚合行累加成总量与按模型统计（通道标签、均值、排序在此完成）。"""
    totals = _EmptyTotals()
    by_model: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        rt = int(r["req_total"] or 0)
        ro = int(r["req_ok"] or 0)
        re_ = int(r["req_err"] or 0)
        rr = int(r["retries"] or 0)
        pt = int(r["prompt_tk"] or 0)
        ct = int(r["cached_tk"] or 0)
        tt = int(r["thought_tk"] or 0)
        ot = int(r["output_tk"] or 0)
        ch = str(r["channel"] or "express")

        totals.total += rt
        totals.ok += ro
        totals.err += re_
        totals.retries += rr
        totals.prompt_tk += pt
        totals.cached_tk += ct
        totals.thought_tk += tt
        totals.output_tk += ot
        if ch == "cookie":
            totals.cookie_req += rt
        elif ch == "express":
            totals.express_req += rt

        mname = str(r["model"] or "unknown")
        agg = by_model.get(mname)
        if agg is None:
            agg = {
                "model": mname,
                "channels": set(),
                "calls": 0, "ok": 0, "err": 0, "retries": 0,
                "prompt_tk": 0, "cached_tk": 0, "thought_tk": 0, "output_tk": 0,
                "ttft_sum": 0.0, "ttft_cnt": 0, "tps_sum": 0.0, "tps_cnt": 0,
            }
            by_model[mname] = agg
        if rt > 0:
            agg["channels"].add(ch)
        agg["calls"] += rt
        agg["ok"] += ro
        agg["err"] += re_
        agg["retries"] += rr
        agg["prompt_tk"] += pt
        agg["cached_tk"] += ct
        agg["thought_tk"] += tt
        agg["output_tk"] += ot
        agg["ttft_sum"] += float(r["ttft_sum"] or 0.0)
        agg["ttft_cnt"] += int(r["ttft_cnt"] or 0)
        agg["tps_sum"] += float(r["tps_sum"] or 0.0)
        agg["tps_cnt"] += int(r["tps_cnt"] or 0)

    models_out: List[Dict[str, Any]] = []
    for mname, agg in by_model.items():
        if agg["calls"] <= 0:
            continue
        total_m_tk = agg["prompt_tk"] + agg["thought_tk"] + agg["output_tk"]
        models_out.append({
            "model": mname,
            "channel": _channel_label(agg["channels"]),
            "calls": agg["calls"],
            "ok": agg["ok"],
            "err": agg["err"],
            "retries": agg["retries"],
            "prompt_tk": agg["prompt_tk"],
            "cached_tk": agg["cached_tk"],
            "thought_tk": agg["thought_tk"],
            "output_tk": agg["output_tk"],
            "total_tk": total_m_tk,
            "avg_ttft": round(agg["ttft_sum"] / agg["ttft_cnt"], 2) if agg["ttft_cnt"] > 0 else None,
            "avg_tps": round(agg["tps_sum"] / agg["tps_cnt"], 1) if agg["tps_cnt"] > 0 else None,
        })
    models_out.sort(key=lambda x: (-x["calls"], -x["total_tk"], x["model"]))
    return totals, models_out


def _channel_label(channels: set) -> str:
    if channels == {"cookie"}:
        return "Cookie"
    if channels == {"express"}:
        return "Express"
    if {"cookie", "express"} <= channels:
        return "双通道"
    return "未确定"


def _sparkline_7d(day_totals: Dict[str, int], today_d: date) -> List[Dict[str, Any]]:
    """固定 7 天连续数组：日期、中文标签与当日请求总量（无数据补 0）。"""
    day_labels = ["6天前", "5天前", "4天前", "3天前", "前天", "昨天", "今日"]
    return [
        {
            "day": (d_obj := today_d - timedelta(days=6 - i)).isoformat(),
            "label": day_labels[i],
            "total": int(day_totals.get(d_obj.isoformat(), 0)),
        }
        for i in range(7)
    ]
