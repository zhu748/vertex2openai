"""公开健康检查与控制台代理连通性测试。"""

import asyncio
import ipaddress
import threading
import time
from typing import Literal

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from console_auth import is_authenticated, require_auth
import config
from runtime_state import app_state, get_effective_proxy_url, get_effective_proxy_urls, mask_proxy_url
from proxy_resolver import ProxyResolveError, classify_proxy_uri, validate_proxy_uri
from proxy_config import (BRIDGE_PROXY_SCHEMES, FORM_PROXY_SCHEMES, ProxyFormatError,
                          build_proxy_uri, parse_proxy_list, proxy_fields)
from proxy_failover import PROXY_FAILURE_STATUSES
from proxy_pool import PoolConflict, ProxyPool
from proxy_import import MAX_IMPORT_BYTES, MAX_IMPORT_ITEMS, preview_proxy_import
from proxy_tls import build_httpx_proxy


router = APIRouter()
PROXY_TEST_TARGET = "https://aiplatform.googleapis.com/"
PROXY_TEST_TIMEOUT_SECONDS = 8.0
PROXY_TEST_TOTAL_SECONDS = 55.0
_probe_slots = threading.BoundedSemaphore(4)

# SEC-P3-6：生产环境可整体禁用代理连通性测试端点（已鉴权管理员仍可借它
# 探测内网端口状态；多租户/共享运维场景建议开启本开关）。
_PROXY_TEST_DISABLED = config.env_flag("DISABLE_PROXY_TEST")  # QUA-P2-7：布尔口径单点定义


def _proxy_host_is_private(target: str) -> bool:
    """SEC-P3-6：代理地址主机是否为字面私网/环回 IP。

    只判字面 IP（域名无法静态判段，交给出站层）：填内网代理地址探测时，
    错误分类与延迟差异可区分内网端口状态，默认拒绝；控制台开启
    proxy_test_allow_private 后放行（确需测试内网节点的场景）。
    """
    try:
        host_part = (target.split("://", 1)[1] if "://" in target else target).split("/", 1)[0]
        host_part = host_part.rsplit("@", 1)[-1]  # 去掉 userinfo
        if host_part.startswith("["):
            # IPv6 字面量：[::1]:1080 —— 括号内才是地址。
            parsed_host = host_part[1:host_part.index("]")] if "]" in host_part else host_part[1:]
        else:
            parsed_host = host_part.split(":")[0]
        addr = ipaddress.ip_address(parsed_host.strip())
    except (ValueError, IndexError):
        return False  # 域名或畸形值：域名交给后续链路，畸形已被格式校验拦
    return addr.is_private or addr.is_loopback or addr.is_link_local


def _probe_payload(*, ok: bool, via_proxy: bool, proxy: str, code: str, target: str, message: str,
                   latency_ms: int = 0, setup_ms: int = 0,
                   status_code: int | None = None, error: str | None = None) -> dict:
    """代理探测统一 JSON 字段；status_code/error 仅在有对应值时附带以兼容旧调用方。"""
    content = {
        "ok": ok,
        "via_proxy": via_proxy,
        "proxy": proxy,
        "latency_ms": latency_ms,
        "setup_ms": setup_ms,
        "code": code,
        "target": target,
        "message": message,
    }
    if status_code is not None:
        content["status_code"] = status_code
    if error is not None:
        content["error"] = error
    return content


def _proxy_display(proxy_url: str, via_proxy: bool) -> str:
    return mask_proxy_url(proxy_url) if via_proxy else "（直连）"


def _private_proxy_denied_response(proxy_target: str, target: str = "vertex") -> JSONResponse:
    # 历史行为：内网拦截走 HTTP 200 + ok=false（前端按业务结果展示），不改状态码。
    return JSONResponse(content=_probe_payload(
        ok=False,
        via_proxy=True,
        proxy=mask_proxy_url(proxy_target),
        code="private_address_blocked",
        target=target,
        message="代理地址指向私网/环回段：错误分类与延迟差异可被用来探测内网端口，默认拒绝。"
                "确需测试内网节点时，请在控制台「运行设置」开启 proxy_test_allow_private。",
        error="private_address_blocked",
    ))


def _healthz_payload() -> dict:
    blocked = False
    try:
        proxy_urls = get_effective_proxy_urls()
    except ProxyResolveError:
        proxy_urls, blocked = [], True
    proxy_url = proxy_urls[0] if proxy_urls else ""
    express_keys = app_state.get_express_keys()
    # healthz 是被监控高频轮询的公开端点：Cookie 账号列表取一次复用，
    # 不再每条各取一遍（每次调用都做全量记录归一化，全程持锁）。
    # cookie_configured 也从同一份列表推导：旧实现额外调 get_google_cookie()，
    # 其内部又做一遍 get_cookie_accounts() 全量归一化——秒级轮询下每次
    # healthz 白做 2 次归一化 + 1 次 Key 归一化的锁竞争（2026-10 优化）。
    accounts = app_state.get_cookie_accounts()
    return {
        "status": "ok",
        "service": "agentplatform2api",
        "mode": app_state.configured_channel_label(),
        "express_keys": {
            "total": len(express_keys),
            "enabled": sum(1 for r in express_keys if r.get("enabled", True)),
        },
        "cookie_configured": any(r["enabled"] for r in accounts),
        "cookie_accounts": {"total": len(accounts),
                            "enabled": sum(r["enabled"] for r in accounts)},
        "proxy": {
            **({"blocked": True} if blocked else {}),
            "enabled": classify_proxy_uri(proxy_url) != "direct",
            "url": mask_proxy_url(proxy_url),  # 脱敏：绝不回传认证凭据
            "urls": [mask_proxy_url(uri) for uri in proxy_urls],
        },
        "time": int(time.time()),
    }


@router.get("/healthz")
async def healthz_get(request: Request):
    # 部署形态详情（通道模式/凭证数量/代理出口）不再未鉴权披露（2026-11
    # S-4 加固）：默认只回 status 供监控探活，登录控制台后附带完整字段。
    if not is_authenticated(request):
        return JSONResponse(content={"status": "ok"})
    return JSONResponse(content=_healthz_payload())


@router.head("/healthz")
async def healthz_head(request: Request):
    # 保留 GET 的表示头部，但在 ASGI 层就省略正文（鉴权口径与 GET 一致）。
    payload = _healthz_payload() if is_authenticated(request) else {"status": "ok"}
    response = JSONResponse(content=payload)
    return Response(headers=dict(response.headers))


class ProxyTestBody(BaseModel):
    proxy_url: str = Field(default="", max_length=16384)
    node_id: str = Field(default="", max_length=64)
    ref: str = Field(default="", max_length=128)
    revision: str = Field(default="", max_length=64)
    target: Literal["vertex", "cookie"] = "vertex"


class ProxyImportBody(BaseModel):
    text: str = Field(max_length=MAX_IMPORT_BYTES)
    type: str = "socks5"
    existing: list[str] = Field(default_factory=list, max_length=MAX_IMPORT_ITEMS)


@router.post("/api/proxy/import-preview")
async def preview_import(body: ProxyImportBody, _auth: bool = Depends(require_auth)):
    try:
        protocols = FORM_PROXY_SCHEMES | BRIDGE_PROXY_SCHEMES
        result = preview_proxy_import(body.text, default_scheme=body.type if body.type in protocols else "socks5",
                                      existing=body.existing)
        return JSONResponse(content=result, headers={"Cache-Control": "no-store"})
    except ProxyFormatError as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)}, headers={"Cache-Control": "no-store"})


class ProxyParseBody(BaseModel):
    text: str = ""
    type: str = "socks5"
    host: str = ""
    port: str | int = ""
    username: str = ""
    password: str = ""
    options: dict[str, str | int | bool] = Field(default_factory=dict)
    name: str = ""
    draft: bool = False


@router.post("/api/proxy/parse")
async def parse_proxy(body: ProxyParseBody, _auth: bool = Depends(require_auth)):
    try:
        value = body.text.strip() or build_proxy_uri(body.type, body.host, body.port, body.username,
                                                   body.password, options=body.options, name=body.name)
        protocols = FORM_PROXY_SCHEMES | BRIDGE_PROXY_SCHEMES
        proxies = parse_proxy_list(value, default_scheme=body.type if body.type in protocols else "socks5",
                                   allow_incomplete=body.draft)
        if not proxies or len(proxies) > 32:
            raise ProxyFormatError("请填写 1–32 条代理。")
        fields = []
        for index, uri in enumerate(proxies):
            if body.draft and uri.split(":", 1)[0] in BRIDGE_PROXY_SCHEMES:
                # Draft parsing has already validated the endpoint and options.
                # Saving, testing and connecting still require full credentials.
                fields.append(proxy_fields(uri, allow_incomplete=True))
                continue
            error = validate_proxy_uri(uri)
            if error:
                raise ProxyFormatError(f"第 {index + 1} 条代理：{error}")
            fields.append(proxy_fields(uri))
        return JSONResponse(content={"proxies": fields},
                            headers={"Cache-Control": "no-store"})
    except ProxyFormatError as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)})


@router.post("/api/proxy/test")
async def test_proxy(body: ProxyTestBody, _auth: bool = Depends(require_auth), request: Request = None):
    from proxy_resolver import ProxyResolveError, ProxyUsage, current_proxy_usage

    # SEC-P3-6：生产可经 DISABLE_PROXY_TEST 整体禁用本端点。
    if _PROXY_TEST_DISABLED:
        return JSONResponse(status_code=403, content=_probe_payload(
            ok=False, via_proxy=bool(body.proxy_url), proxy=mask_proxy_url(body.proxy_url),
            code="disabled", target=body.target,
            message="代理连通性测试已被 DISABLE_PROXY_TEST 禁用。",
        ))

    if body.node_id or body.ref:
        try:
            candidate = await asyncio.to_thread(ProxyPool(app_state).test_uri, body.node_id, body.ref, body.revision)
        except (ValueError, ProxyResolveError) as exc:
            return JSONResponse(status_code=409 if isinstance(exc, PoolConflict) else 400,
                                content=_probe_payload(
                                    ok=False, via_proxy=True, proxy="（节点池）",
                                    code="pool_conflict" if isinstance(exc, PoolConflict) else "invalid_node",
                                    target=body.target, message=str(exc), error=str(exc),
                                ),
                                headers={"Cache-Control": "no-store"})
        body = body.model_copy(update={"proxy_url": candidate})
    if not _probe_slots.acquire(blocking=False):
        return JSONResponse(status_code=429, content=_probe_payload(
            ok=False, via_proxy=bool(body.proxy_url), proxy=mask_proxy_url(body.proxy_url),
            code="busy", target=body.target, message="其他代理正在测试，请稍后重试。",
        ),
                            headers={"Cache-Control": "no-store", "Retry-After": "2"})
    usage = ProxyUsage(temporary=True)
    token = current_proxy_usage.set(usage)
    task = asyncio.create_task(_test_proxy_candidate(body))
    disconnected = asyncio.Event()

    async def watch_disconnect():
        while True:
            if await request.is_disconnected():
                disconnected.set()
                task.cancel()
                return
            await asyncio.sleep(0.2)

    watcher = asyncio.create_task(watch_disconnect()) if request is not None else None
    try:
        async with asyncio.timeout(PROXY_TEST_TOTAL_SECONDS):
            response = await task
        response.headers["Cache-Control"] = "no-store"
        return response
    except asyncio.CancelledError:
        if disconnected.is_set():
            return Response(status_code=499, headers={"Cache-Control": "no-store"})
        raise
    except TimeoutError:
        return JSONResponse(content=_probe_payload(
            ok=False, via_proxy=bool(body.proxy_url), proxy=mask_proxy_url(body.proxy_url),
            code="timeout", target=body.target, latency_ms=0,
            message="本次探测超过总时限，节点可能启动较慢，可稍后重试。",
        ),
                            headers={"Cache-Control": "no-store"})
    finally:
        task.cancel()
        if watcher is not None:
            watcher.cancel()
        await asyncio.gather(task, *([watcher] if watcher is not None else []), return_exceptions=True)
        current_proxy_usage.reset(token)
        try:
            await asyncio.to_thread(usage.close)
        finally:
            _probe_slots.release()


def _static_proxy_check(candidate: str, target: str):
    """静态格式校验、默认代理解析与内网闸门；失败返回 JSONResponse，通过返回 (proxy_url, via_proxy)。"""
    format_error = validate_proxy_uri(candidate)
    if format_error:
        return JSONResponse(
            status_code=400,
            content=_probe_payload(
                ok=False,
                via_proxy=bool(candidate),
                proxy=mask_proxy_url(candidate),
                code="invalid_proxy",
                target=target,
                message="代理地址格式不合法：" + format_error,
                error=format_error,
            ),
        )
    try:
        proxy_url = candidate or get_effective_proxy_url()
    except ProxyResolveError as exc:
        return JSONResponse(status_code=400, content=_probe_payload(
            ok=False, via_proxy=False, proxy="（直连）", code="proxy_resolve",
            target=target, message=str(exc), error=str(exc),
        ))
    via_proxy = classify_proxy_uri(proxy_url) != "direct"
    # SEC-P3-6：内网代理地址默认拒绝（探测面），开关见 proxy_test_allow_private。
    if via_proxy and _proxy_host_is_private(proxy_url) and not bool(
            app_state.get_setting("proxy_test_allow_private", False)):
        return _private_proxy_denied_response(proxy_url, target)
    return proxy_url, via_proxy


async def _convert_proxy_for_probe(proxy_url: str, via_proxy: bool, target: str, setup_started: float):
    """多协议转本地 socks5；失败返回 JSONResponse（HTTP 200），成功返回 (resolved_target, setup_ms)。"""
    from proxy_resolver import ProxyResolveError, resolve_proxy_uri_async

    try:
        # 异步版：sing-box 首次启动放线程池，不卡事件循环
        resolved_target = await resolve_proxy_uri_async(proxy_url)
    except ProxyResolveError as exc:
        setup_ms = int((asyncio.get_running_loop().time() - setup_started) * 1000)
        return JSONResponse(content=_probe_payload(
            ok=False,
            via_proxy=via_proxy,
            proxy=_proxy_display(proxy_url, via_proxy),
            latency_ms=0,
            setup_ms=setup_ms,
            code="conversion",
            target=target,
            message="代理协议转换失败（未发出任何请求，未降级直连）：" + str(exc),
            error=str(exc),
        ))
    setup_ms = int((asyncio.get_running_loop().time() - setup_started) * 1000)
    return resolved_target, setup_ms


async def _send_probe_request(resolved_target: str, target: str):
    """经已转换出口向目标站发一次带指纹 UA 的 GET（跟随重定向关闭，避免跳出代理口径）。"""
    import httpx as _httpx

    client_kwargs = {
        "timeout": _httpx.Timeout(
            connect=PROXY_TEST_TIMEOUT_SECONDS,
            read=PROXY_TEST_TIMEOUT_SECONDS,
            write=PROXY_TEST_TIMEOUT_SECONDS,
            pool=PROXY_TEST_TIMEOUT_SECONDS,
        ),
        "follow_redirects": False,
        "trust_env": False,
    }
    if resolved_target:
        client_kwargs["proxy"] = build_httpx_proxy(resolved_target, verify=config.SSL_CERT_FILE or True)
    if config.SSL_CERT_FILE:
        client_kwargs["verify"] = config.SSL_CERT_FILE
    async with _httpx.AsyncClient(**client_kwargs) as client:
        # 指纹头跟随控制台 express_ua_profile：发往 Google 的探测请求
        # 也不该带 python-httpx UA（风控日志里最显眼的脚本特征）。
        from express_fingerprint import build_direct_headers

        target_url = PROXY_TEST_TARGET if target == "vertex" else "https://cloudconsole-pa.clients6.google.com/"
        return await client.get(target_url, headers=build_direct_headers())


def _classify_probe_response(resp, *, via_proxy: bool, proxy_label: str, latency_ms: int,
                             setup_ms: int, target: str) -> JSONResponse:
    """HTTP 状态分类：403/404 等目标站响应证明链路可达；407 与网关错误不算可用出口。"""
    ok = resp.status_code not in PROXY_FAILURE_STATUSES
    if resp.status_code == 407:
        message = "代理认证失败（HTTP 407），请检查代理账号和密码"
    elif not ok:
        message = f"代理或上游网关返回 HTTP {resp.status_code}，请稍后重测或更换出口"
    else:
        message = ("代理连通成功" if via_proxy else "直连 Google 成功") + f"，目标站返回 HTTP {resp.status_code}"
    return JSONResponse(content=_probe_payload(
        ok=ok,
        via_proxy=via_proxy,
        proxy=proxy_label,
        latency_ms=latency_ms,
        setup_ms=setup_ms,
        code="reachable" if ok else "authentication" if resp.status_code == 407 else "gateway",
        target=target,
        message=message,
        status_code=resp.status_code,
    ))


def _classify_probe_exception(exc: Exception, *, via_proxy: bool, proxy_label: str, latency_ms: int,
                              setup_ms: int, target: str) -> JSONResponse:
    """网络异常分类：error 只记异常类名，message 不含上游原始异常文本（避免泄漏凭据）。"""
    import httpx as _httpx

    if isinstance(exc, _httpx.TimeoutException):
        code, detail = "timeout", "连接或响应超时，可稍后重试。"
    elif isinstance(exc, _httpx.ProxyError):
        code, detail = "proxy", "代理握手或认证失败，请检查协议、账号和密码。"
    elif isinstance(exc, _httpx.ConnectError):
        code, detail = "connection", "无法建立连接，请检查地址、DNS、端口和证书。"
    else:
        code, detail = "network", "网络请求失败，请检查代理状态后重试。"
    return JSONResponse(content=_probe_payload(
        ok=False,
        via_proxy=via_proxy,
        proxy=proxy_label,
        latency_ms=latency_ms,
        setup_ms=setup_ms,
        code=code,
        target=target,
        message=("代理连通失败" if via_proxy else "直连 Google 失败")
        + "：" + detail
        + "若节点实为 TURN / TURNS / SSTP，请在代理编辑器先选择对应类型再粘贴"
        "（不带协议前缀的地址会被识别成 SOCKS5/HTTP），保存后重测。",
        error=type(exc).__name__,
    ))


async def _test_proxy_candidate(body: ProxyTestBody) -> JSONResponse:
    candidate = (body.proxy_url or "").strip()
    # 先做静态格式与内网闸门校验，畸形值立即返回（不用等 8 秒超时）。
    checked = _static_proxy_check(candidate, body.target)
    if isinstance(checked, JSONResponse):
        return checked
    proxy_url, via_proxy = checked

    # 多协议转换：vless/vmess/trojan/ss/socks4/hysteria2/tuic 在此转成本地
    # socks5（首个请求时惰性启动 sing-box）；转换失败绝不降级直连。
    setup_started = asyncio.get_running_loop().time()
    converted = await _convert_proxy_for_probe(proxy_url, via_proxy, body.target, setup_started)
    if isinstance(converted, JSONResponse):
        return converted
    resolved_target, setup_ms = converted

    proxy_label = _proxy_display(proxy_url, via_proxy)
    started = time.monotonic()
    try:
        resp = await _send_probe_request(resolved_target, body.target)
    except Exception as exc:
        latency_ms = int((time.monotonic() - started) * 1000)
        return _classify_probe_exception(
            exc, via_proxy=via_proxy, proxy_label=proxy_label,
            latency_ms=latency_ms, setup_ms=setup_ms, target=body.target,
        )
    latency_ms = int((time.monotonic() - started) * 1000)
    return _classify_probe_response(
        resp, via_proxy=via_proxy, proxy_label=proxy_label,
        latency_ms=latency_ms, setup_ms=setup_ms, target=body.target,
    )
