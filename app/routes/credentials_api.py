"""Express Key 列表、项目探测与 Cookie 凭证管理。"""

import asyncio
import math

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

import express_key_probe
from auth import constant_time_equal
from credential_config import credential_target, mask_cookie
from console_auth import (
    clear_login_failure,
    client_ip,
    login_retry_after,
    record_login_failure,
    require_auth,
    resolve_admin_password,
)
from cookie_auth import validate_cookie
from credential_config import parse_cookie_header
from cookie_probe import probe_all as probe_cookie_accounts
from cookie_refresh import RefreshInProgressError, refresh_once as refresh_cookie_accounts
from lifecycle import start_background_task
from proxy_resolver import validate_proxy_uri
from proxy_pool import PoolConflict
from proxy_config import ProxyFormatError, parse_proxy_list
from credential_repository import CookieAccountConflictError, CredentialRevisionConflictError
from runtime_state import app_state
from logger import log


router = APIRouter()


class ExpressKeysBody(BaseModel):
    keys: list
    revision: str | None = None


class ProbeBody(BaseModel):
    key: str = ""  # 指定单个 Key 探测
    all: bool = False  # 探测全部
    force: bool = False  # 忽略「已有 Project ID / 人工填写」的跳过规则


class KeyProjectBody(BaseModel):
    key: str
    project_id: str = ""


def _express_keys_payload(receipt: tuple[list, str] | None = None) -> dict:
    """控制台按用户要求**明文**返回 Key（控制台本身有密码保护）；日志里仍打掩码。"""
    records, revision = receipt if receipt is not None else app_state.credential_snapshot("keys", committed=True)
    return {
        "revision": revision,
        "keys": records,
        "lab_targets": [credential_target("express", rec) for rec in records],
        "total": len(records),
        "enabled": sum(1 for r in records if r.get("enabled", True)),
        "roundrobin": bool(app_state.get_committed_settings("roundrobin")["roundrobin"]),
        "env_import_done": True,
    }


def _validate_account_proxies(item, label):
    if "proxy_fallback" in item and not isinstance(item["proxy_fallback"], bool):
        return f"{label} 的 proxy_fallback 必须是布尔值。"
    if "enabled" in item and not isinstance(item["enabled"], bool):
        return f"{label} 的 enabled 必须是布尔值。"
    try:
        proxies = parse_proxy_list(item.get("proxies") if "proxies" in item else item.get("proxy", ""))
    except ProxyFormatError as exc:
        return f"{label}：{exc}"
    if len(proxies) > 32:
        return f"{label} 最多设置 32 条代理。"
    for index, proxy in enumerate(proxies):
        err = validate_proxy_uri(proxy)
        if err:
            return f"{label} 第 {index + 1} 条专属代理格式不合法：{err}"
    return None


@router.get("/api/express-keys")
async def list_express_keys(_auth: bool = Depends(require_auth)):
    return JSONResponse(content=_express_keys_payload(), headers={"Cache-Control": "no-store"})


@router.post("/api/express-keys")
async def save_express_keys(body: ExpressKeysBody, request: Request, _auth: bool = Depends(require_auth)):
    """整表覆盖保存（增删改都走这里），立即热生效，无需重启。

    保存空列表是合法操作：之后即使环境变量 VERTEX_EXPRESS_API_KEY 仍有值，
    启动时也不会再把 Key 复种回来（见 runtime_state.import_env_express_keys_once）。
    Key 级代理（proxy 字段）在此做静态格式校验：畸形代理一旦存进去，
    该 Key 的所有请求都会统一失败且报错晦涩，必须前置拦截。
    """
    seen = set()
    for idx, item in enumerate(body.keys):
        if not isinstance(item, dict):
            return JSONResponse(status_code=400, content={"error": "每条 Key 记录必须是对象。"})
        for field in ("key", "project_id", "project_source", "note"):
            if field in item and not isinstance(item[field], str):
                return JSONResponse(status_code=400, content={"error": f"第 {idx + 1} 个 Key 的 {field} 必须是字符串。"})
        key = item.get("key", "").strip()
        if not key:
            return JSONResponse(status_code=400, content={"error": f"第 {idx + 1} 个 Key 不能为空。"})
        if key in seen:
            return JSONResponse(status_code=400, content={"error": f"第 {idx + 1} 个 Key 与前面的记录重复。"})
        seen.add(key)
        detected = item.get("detected_at", 0)
        if (isinstance(detected, bool) or not isinstance(detected, (int, float))
                or detected < 0 or (isinstance(detected, float) and not math.isfinite(detected))):
            return JSONResponse(status_code=400, content={"error": f"第 {idx + 1} 个 Key 的 detected_at 必须是有限的非负时间戳。"})
        err = _validate_account_proxies(item, f"第 {idx + 1} 个 Key")
        if err:
            masked = express_key_probe.mask_key(str(item.get("key", "") or ""))
            return JSONResponse(
                status_code=400,
                content={
                    "error": f"第 {idx + 1} 个 Key（{masked}）的专属代理格式不合法：{err}",
                },
            )
    try:
        receipt = await asyncio.to_thread(app_state.set_express_keys, body.keys,
                                          expected_revision=body.revision, with_revision=True)
    except (CredentialRevisionConflictError, PoolConflict) as exc:
        return JSONResponse(status_code=409, content={"error": str(exc)}, headers={"Cache-Control": "no-store"})
    request.app.state.express_key_manager.refresh_keys()
    # 新加进来、还没有 Project ID 的 Key 立刻在后台探一次
    pending = [r["key"] for r in receipt[0] if r.get("enabled", True) and not r.get("project_id")]
    if pending:
        start_background_task(express_key_probe.probe_all(keys=pending))
    payload = _express_keys_payload(receipt)
    payload["status"] = "success"
    return JSONResponse(content=payload, headers={"Cache-Control": "no-store"})


class CookieAccountsBody(BaseModel):
    accounts: list
    revision: str | None = None


def _cookie_accounts_payload(receipt: tuple[list, str] | None = None):
    from credential_manager import credential_manager
    records, revision = receipt if receipt is not None else app_state.credential_snapshot("cookies", committed=True)
    health = credential_manager.cookie_health_snapshot(for_records=records)
    accounts = [{**{k: v for k, v in rec.items() if k != "cookie"},
                 "cookie_configured": bool(rec["cookie"]), "cookie_preview": mask_cookie(rec["cookie"]),
                 "health": health.get(rec["id"], {"cooldown_remaining": 0.0, "failures": 0})}
                for rec in records]
    return {"revision": revision, "accounts": accounts, "total": len(accounts),
            "enabled": sum(r["enabled"] for r in accounts),
            "lab_targets": [credential_target("cookie", rec) if rec["cookie"] and rec["project_id"] else ""
                            for rec in records]}


@router.get("/api/cookie-accounts")
async def list_cookie_accounts(_auth: bool = Depends(require_auth)):
    return JSONResponse(content=_cookie_accounts_payload(), headers={"Cache-Control": "no-store"})


@router.post("/api/cookie-accounts")
async def save_cookie_accounts(body: CookieAccountsBody, _auth: bool = Depends(require_auth)):
    existing = {rec["id"]: rec for rec in app_state.get_cookie_accounts()}
    clean, ids, cookies, preserve_cookie_ids = [], set(), set(), set()
    for index, item in enumerate(body.accounts):
        label = f"第 {index + 1} 个 Cookie 账号"
        if not isinstance(item, dict):
            return JSONResponse(status_code=400, content={"error": f"{label}必须是对象。"})
        record = dict(item)
        record_id = record.get("id", "")
        if not isinstance(record_id, str) or len(record_id) > 100:
            return JSONResponse(status_code=400, content={"error": f"{label}的 ID 无效。"})
        record_id = record_id.strip()
        record["id"] = record_id
        cookie = record.get("cookie", "")
        if not isinstance(cookie, str):
            return JSONResponse(status_code=400, content={"error": f"{label}的 Cookie 必须是字符串。"})
        if cookie.strip():
            try:
                cookie = parse_cookie_header(cookie)
            except (ValueError, TypeError):
                return JSONResponse(status_code=400, content={"error": f"{label}的 Cookie JSON 无效。"})
        else:
            cookie = existing.get(record_id, {}).get("cookie", "")
            if cookie:
                preserve_cookie_ids.add(record_id)
        validation = validate_cookie(cookie)
        if not validation["valid"]:
            return JSONResponse(status_code=400, content={"error": f"{label}：{validation['message']}"})
        for field in ("project_id", "note"):
            if field in record and not isinstance(record[field], str):
                return JSONResponse(status_code=400, content={"error": f"{label}的 {field} 必须是字符串。"})
        project = record.get("project_id", "").strip()
        if record.get("enabled", True) and not project:
            return JSONResponse(status_code=400, content={"error": f"{label}启用前需要填写 Project ID。"})
        error = _validate_account_proxies(record, label)
        if error:
            return JSONResponse(status_code=400, content={"error": error})
        if (record_id and record_id in ids) or cookie in cookies:
            return JSONResponse(status_code=400, content={"error": f"{label}与前面的账号重复。"})
        ids.add(record_id)
        cookies.add(cookie)
        record.update(cookie=cookie, project_id=project)
        clean.append(record)
    try:
        receipt = await asyncio.to_thread(app_state.set_cookie_accounts, clean, preserve_cookie_ids=preserve_cookie_ids,
                                          expected_revision=body.revision, with_revision=True)
    except (CookieAccountConflictError, CredentialRevisionConflictError, PoolConflict) as exc:
        return JSONResponse(status_code=409, content={"error": str(exc)}, headers={"Cache-Control": "no-store"})
    return JSONResponse(content={"status": "success", **_cookie_accounts_payload(receipt)},
                        headers={"Cache-Control": "no-store"})


class CookieTestBody(BaseModel):
    id: str = ""  # 指定账号 ID；空 = 测试全部启用账号


class RevealBody(CookieTestBody):
    # SEC-P3-4：读取 Cookie 明文前需二次输入控制台口令。会话 Cookie 被
    # 劫持（XSS / 设备失窃）时，攻击者没有口令仍拿不到凭证本体。
    password: str = ""


@router.post("/api/cookie-accounts/reveal")
async def reveal_cookie_account(body: RevealBody, request: Request, _auth: bool = Depends(require_auth)):
    """Return one saved Cookie only after password re-confirmation.

    二次验证口径与登录一致（优先 ADMIN_PASSWORD，未设置回退 API_KEY），
    并复用登录的指数退避限速：被劫持的会话无法高频爆破口令。
    每次 reveal（含失败尝试）都写审计日志，凭证读取留痕。
    """
    headers = {"Cache-Control": "no-store", "Pragma": "no-cache"}
    account_id = body.id.strip()
    ip = client_ip(request)
    remain = login_retry_after(ip)
    if remain > 0:
        return JSONResponse(status_code=429, content={"error": f"尝试过于频繁，请 {remain} 秒后再试"},
                            headers={**headers, "Retry-After": str(remain)})
    admin_password = resolve_admin_password()
    if not admin_password or not constant_time_equal(body.password, admin_password):
        record_login_failure(ip)
        log.info(f"[审计] Cookie reveal 二次口令验证失败：账号 {account_id or '未指定'}，来自 {ip}。")
        return JSONResponse(status_code=403, content={"error": "控制台口令验证失败，无法读取 Cookie。"},
                            headers=headers)
    clear_login_failure(ip)
    if not account_id:
        return JSONResponse(status_code=400, content={"error": "请选择一个已保存的 Cookie 账号。"}, headers=headers)
    record = next((rec for rec in app_state.get_cookie_accounts() if rec["id"] == account_id), None)
    if record is None:
        return JSONResponse(status_code=404, content={"error": "Cookie 账号不存在或已删除。"}, headers=headers)
    log.info(f"[审计] Cookie reveal：账号 {record['id']} 的 Cookie 明文由 {ip} 读取。")
    return JSONResponse(content={"id": record["id"], "cookie": record["cookie"]}, headers=headers)


@router.post("/api/cookie-accounts/refresh")
async def refresh_cookie_accounts_api(body: CookieTestBody, _auth: bool = Depends(require_auth)):
    """Refresh saved enabled accounts without changing the automatic setting."""
    accounts = [rec for rec in app_state.get_cookie_accounts() if rec["enabled"]]
    if body.id.strip():
        accounts = [rec for rec in accounts if rec["id"] == body.id.strip()]
    if not accounts:
        return JSONResponse(status_code=404, content={"error": "没有匹配的已保存且启用的 Cookie 账号。"},
                            headers={"Cache-Control": "no-store"})
    try:
        results = await refresh_cookie_accounts(accounts)
    except RefreshInProgressError as exc:
        return JSONResponse(status_code=409, content={"error": str(exc)}, headers={"Cache-Control": "no-store"})
    return JSONResponse(content={
        "results": results, "total": len(results),
        "refreshed": sum(r["status"] == "refreshed" for r in results),
        "unchanged": sum(r["status"] == "unchanged" for r in results),
        "skipped": sum(r["status"] == "skipped" for r in results),
        "errors": sum(r["status"] == "error" for r in results),
    }, headers={"Cache-Control": "no-store"})


@router.post("/api/cookie-accounts/test")
async def test_cookie_accounts(body: CookieTestBody, _auth: bool = Depends(require_auth)):
    accounts = [{"id": rec["id"], "note": rec["note"]} for rec in app_state.get_cookie_accounts() if rec["enabled"]]
    if body.id.strip():
        accounts = [rec for rec in accounts if rec["id"] == body.id.strip()]
    if not accounts:
        return JSONResponse(status_code=404, content={"error": "没有匹配的启用 Cookie 账号。"})
    results = await probe_cookie_accounts(accounts, resolve=app_state.get_cookie_dispatch_account)
    from credential_manager import credential_manager
    health = credential_manager.cookie_health_snapshot()
    for result in results:
        result["health"] = health.get(result["id"], {"cooldown_remaining": 0.0, "failures": 0})
    return JSONResponse(content={
        "results": results, "total": len(results),
        "valid": sum(r["status"] == "valid" for r in results),
        "invalid": sum(r["status"] == "invalid" for r in results),
        "errors": sum(r["status"] == "error" for r in results),
        "skipped": sum(r["status"] == "skipped" for r in results),
    }, headers={"Cache-Control": "no-store"})


@router.post("/api/express-keys/probe")
async def probe_express_keys(body: ProbeBody, _auth: bool = Depends(require_auth)):
    """手动触发探测：指定单个 Key，或 all=true 探测全部。"""
    if body.all:
        results = await express_key_probe.probe_all(force=body.force)
    else:
        key = (body.key or "").strip()
        if not key:
            return JSONResponse(status_code=400, content={"error": "请提供 key，或设 all=true。"})
        results = [await express_key_probe.probe_and_store(key, force=body.force)]
    payload = _express_keys_payload()
    payload["results"] = results
    return JSONResponse(content=payload, headers={"Cache-Control": "no-store"})


@router.post("/api/express-keys/project")
async def set_express_key_project(body: KeyProjectBody, _auth: bool = Depends(require_auth)):
    """人工覆盖某个 Key 的 Project ID（来源标记为 manual，自动探测不会再覆盖它）。"""
    try:
        receipt = await asyncio.to_thread(
            app_state.update_express_key_project, body.key, body.project_id,
            source=("manual" if body.project_id.strip() else ""), with_revision=True,
        )
    except CredentialRevisionConflictError as exc:
        return JSONResponse(status_code=409, content={"error": str(exc)}, headers={"Cache-Control": "no-store"})
    if not receipt:
        return JSONResponse(status_code=404, content={"error": "该 Key 不在列表中。"})
    payload = _express_keys_payload(receipt)
    payload["status"] = "success"
    return JSONResponse(content=payload, headers={"Cache-Control": "no-store"})


class CookieSetting(BaseModel):
    cookie: str = ""  # 留空 = 保持现有 Cookie
    project_id: str = ""


@router.post("/api/cookie")
async def set_google_cookie(setting: CookieSetting, _auth: bool = Depends(require_auth)):
    """保存 Cookie 与 Project ID。

    S-1：cookie 传空字符串表示「保持现有 Cookie 不变，只更新 Project ID」，
    这样前端就不需要为了改 Project ID 而把完整 Cookie 再取回来一次。
    """
    new_cookie = (setting.cookie or "").strip()
    project_id = (setting.project_id or "").strip()

    if new_cookie:
        validation = validate_cookie(new_cookie)
        if not validation["valid"]:
            return JSONResponse(status_code=400, content={"error": validation["message"]})
        message = validation["message"]
    else:
        message = "✅ 已保留原有 Cookie，仅更新 Project ID。"

    try:
        saved = await asyncio.to_thread(app_state.set_cookie_credentials, new_cookie, project_id)
    except CookieAccountConflictError as exc:
        return JSONResponse(status_code=409, content={"error": str(exc)})
    if not saved:
        return JSONResponse(status_code=400, content={"error": "尚未配置 Cookie，请粘贴完整的 Google Cookie。"})
    return JSONResponse(content={"status": "success", "message": message})
