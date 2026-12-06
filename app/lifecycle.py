"""应用启动、后台任务登记与资源关闭。"""

import asyncio
from typing import AsyncIterator, Coroutine, Any
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI

import config
import express_key_probe
from client_pool import close_all_clients
from config import DEFAULT_API_KEY
from image_processing import reset_image_clients
from keepalive import keepalive_service
from model_loader import close_models_refresh, get_models_config, schedule_models_refresh
from proxy_resolver import (bridge_manager, find_bridge_binary, singbox_available,
                            singbox_manager, singbox_version)
from resumable import resumable_store
from runtime_state import app_state, get_effective_proxy_url, mask_proxy_url


_background_tasks: set[asyncio.Task] = set()
# 关机窗口标记：置位后新注册的后台任务立即取消，防止收尾期间的任务
# 躳过排空循环泄漏成孤儿（ asyncio.run 结束后仍在运行/未 await）。
_shutting_down = False


def start_background_task(coro: Coroutine[Any, Any, Any]) -> asyncio.Task:
    """持有后台任务，报告异常，并在应用关闭时统一取消和等待。"""
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    if _shutting_down:
        task.cancel()

    def finished(completed: asyncio.Task) -> None:
        _background_tasks.discard(completed)
        if not completed.cancelled():
            error = completed.exception()
            if error is not None:
                print(f"⚠️ [后台任务] {type(error).__name__}: {error}")

    task.add_done_callback(finished)
    return task


async def _probe_express_projects_on_startup() -> None:
    """启动后异步探测尚无 Project ID 的 Express Key（失败不影响服务）。"""
    try:
        pending = [r["key"] for r in app_state.get_express_keys()
                   if r.get("enabled", True) and not r.get("project_id")]
        if not pending:
            return
        print(
            f"🔎 [密钥探测] 启动探测：{len(pending)} 个 Key 尚无 Project ID，正在用不存在的模型名调 generateContent 探测。"
        )
        await express_key_probe.probe_all(keys=pending)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"⚠️ [密钥探测] 启动探测失败（不影响服务）：{type(e).__name__} - {e}")


def enforce_strong_api_key() -> None:
    """SEC-P1-1（2026-11 收紧）：出厂默认口令默认拒绝启动。

    此前仅公开托管环境（HuggingFace Space）硬失败，普通 Docker 部署
    只打告警照常服务——照抄 compose 示例部署的用户等于把控制台
    （可读写完整 Google Cookie）敞开在公网。现在除 ALLOW_DEFAULT_KEY
    显式放行外一律拒绝；弱口令清单同时覆盖代码默认值与 compose 示例
    里的占位口令（两者都是公开已知的）。
    独立成函数便于单独测试（完整 lifespan 依赖外部资源，不宜在单元
    测试中拉起）。
    """
    weak_api_keys = (DEFAULT_API_KEY, "change-me-please")
    if config.API_KEY not in weak_api_keys:
        return
    public_host = any(os.environ.get(k) for k in ("SPACE_ID", "SPACE_HOST", "HF_SPACE_ID"))
    shown_key = config.API_KEY
    if config.env_flag("ALLOW_DEFAULT_KEY"):  # QUA-P2-7：布尔口径单点定义（同时接受 on/首尾空白）
        print(
            f"⚠️ [安全警告] 已通过 ALLOW_DEFAULT_KEY 显式放行弱口令 {shown_key}，"
            "仅建议本地调试使用，公网部署必须设置强口令。"
        )
        return
    raise RuntimeError(
        f"API_KEY 仍为出厂弱口令 {shown_key}，拒绝启动。\n"
        "该口令同时是控制台登录密码，而控制台可以读写完整的 Google 会话 Cookie，"
        "弱口令运行形同把 Google 账号敞开。\n"
        "请设置一个强 API_KEY 后重启；仅本地调试可设 ALLOW_DEFAULT_KEY=true 显式放行。"
        if not public_host else
        f"检测到公开托管环境（HuggingFace Space 等）且 API_KEY 仍为弱口令 {shown_key}。\n"
        "该口令同时是控制台登录密码，而控制台可以读写完整的 Google 会话 Cookie。\n"
        "请设置一个强 API_KEY 后重启；确需临时放行可设 ALLOW_DEFAULT_KEY=true。"
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global _shutting_down
    _shutting_down = False
    app_state.refresh_failed_body_capture()
    singbox_manager.reopen()
    bridge_manager.reopen()
    print("🚀 [服务启动] agentplatform2api 适配器已启动（Express API Key / Cookie 直连 双通道）。")

    enforce_strong_api_key()
    express_key_manager = app.state.express_key_manager

    # 多账号 Express Key：环境变量只做**一次性**初始导入，之后以控制台保存的列表为准。
    # （用户在控制台把列表清空并保存后，这里不会再把环境变量里的 Key 复种回来。）
    app_state.import_env_express_keys_once(config.ENV_EXPRESS_KEYS)
    app_state.import_env_cookie_accounts_once()
    app_state.initialize_channel_mode_once()
    await _report_startup_state(express_key_manager)
    from console_history import history
    from request_tracking import request_registry

    await _start_background_services(history, request_registry)
    try:
        yield
    finally:
        await _shutdown(history, request_registry)


async def _report_startup_state(express_key_manager: Any) -> None:
    """启动日志：通道与凭证概况、模型列表、网络出口、代理工具链与指纹状态（只读探测，不改变配置）。"""
    print(f"🔀 [通道调度] {app_state.get_channel_mode()}；"
          f"Cookie 账号 {sum(r['enabled'] for r in app_state.get_cookie_accounts())} 个启用。")
    # SEC-P2-4：已存凭证（Cookie / Express Key）时提醒 TLS——登录口令与控制台
    # 里粘贴/回传的完整 Google Cookie 都在明文 HTTP 上裸奔；无法在启动期探测
    # 实际入站协议（取决于反代），改为一条固定提醒 + 登录时动态告警兜底。
    has_credentials = bool(app_state.get_cookie_accounts()) or bool(app_state.get_express_keys())
    if has_credentials and not config.env_flag("FORCE_SECURE_COOKIE"):
        # QUA-P2-7：口径与 console_auth 统一为布尔字面量（此前「非空即真」，
        # 设 =false / =0 也会被误认为已强制 Secure 而吞掉提醒）。
        print("🔒 [安全提醒] 已存有 Google 凭证：公网部署务必经 HTTPS 反代暴露本服务"
              "（并设 FORCE_SECURE_COOKIE=true），否则控制台传输的 Cookie 会明文过网。")
    if express_key_manager.get_total_keys() > 0:
        print(f"✅ [密钥配置] 已加载 {express_key_manager.get_total_keys()} 个 Express API Key。")
    else:
        print(
            "⚠️ [密钥配置] 未配置任何 Express API Key（控制台「通道与凭证」页可随时添加）。"
            "若不启用 Cookie 直连模式，聊天请求将会报错。"
        )
    # 本地模型列表立即可用；远程刷新不再阻塞启动和健康检查。
    await get_models_config()
    schedule_models_refresh()

    # 网络出口状态：让“代理到底启没启用”一眼可见（控制台「通道与凭证」页可热改）。
    proxy_now = get_effective_proxy_url()
    if proxy_now:
        print(
            f"🌐 [网络] 出站代理已启用：{mask_proxy_url(proxy_now)}（控制台「通道与凭证」页可热改，保存后无需重启）。"
        )
    else:
        print(
            "🌐 [网络] 未配置出站代理，直连 Google 上游（控制台「通道与凭证」页可配置，或设环境变量 PROXY_URL）。"
        )

    # 多协议代理支持（socks4/vless/vmess/trojan/ss/hysteria2/tuic → 本地 sing-box 转换）：
    # 提前报告 sing-box 可用性，用户填 vless:// 链接而环境缺 sing-box 时
    # 能在启动日志里直接看到原因（请求时也会明确报错，绝不静默直连）。
    try:
        if singbox_available():
            # 子进程探测放线程：singbox_version 内部是 subprocess.run（超时
            # 10s），在事件循环上直跑会拖慢启动接收流量（结果有缓存，仅首次）。
            version = await asyncio.to_thread(singbox_version)
            print(
                f"🛰️ [多协议代理] sing-box 就绪（{version or '版本未知'}）："
                "vless/vmess/trojan/ss/socks4/hysteria2/tuic 分享链接可直接作为代理使用，"
                "首个请求时自动转换成本地 socks5。"
            )
        else:
            print(
                "⚠️ [多协议代理] 未找到 sing-box：vless/vmess/trojan/ss/socks4/hysteria2/tuic "
                "等协议不可用（http/socks5 不受影响）。Docker 镜像已内置；本地部署请安装 "
                "sing-box 或设 SINGBOX_BIN 指向可执行文件。"
            )
    except Exception as e:
        print(f"⚠️ [多协议代理] sing-box 状态探测失败：{e}")
    print("🛰️ [TURN/SSTP] 转换器就绪，节点首次使用时启动。" if find_bridge_binary()
          else "ℹ️ [TURN/SSTP] 转换器未安装；使用新 Docker 镜像或设置 PROXY_BRIDGE_BIN 可启用。")

    # Cookie 通道指纹伪装状态（curl_cffi）
    try:
        from impersonate import get_impersonate_profile

        fp = get_impersonate_profile()
        if fp != "off":
            print(
                f"🎭 [指纹伪装] Cookie 通道已启用 curl_cffi 浏览器伪装：{fp}"
                "（TLS 指纹 + 浏览器请求头，控制台「通道与凭证」页可热改/off 关闭）。"
            )
        else:
            print(
                "🎭 [指纹伪装] Cookie 通道指纹伪装已关闭（httpx 原始行为，可在控制台「通道与凭证」页开启）。"
            )
    except Exception as e:
        print(f"⚠️ [指纹伪装] 状态读取失败：{e}")

    # Express 通道请求头指纹状态（SDK 通道 + 全部裸 httpx 出站点）
    try:
        from express_fingerprint import describe_current_profile

        print(
            f"🪪 [请求头指纹] Express API Key 通道：{describe_current_profile()}"
            "（控制台「通道与凭证」页可热改；同时作用于 Gemini 原生透传 / Key 探测 / 模型配置 / 代理测试）。"
        )
    except Exception as e:
        print(f"⚠️ [请求头指纹] 状态读取失败：{e}")
    print(
        "🔁 [Gemini 透传] 原生格式端点已开启：POST /v1beta/models/{model}:generateContent"
        " / :streamGenerateContent / :countTokens（鉴权与 OpenAI 端点一致，三种原生 Key 写法均支持）。"
    )



async def _start_background_services(history: Any, request_registry: Any) -> None:
    """保活、Key 归属探测、缓冲清理、Cookie 续期与请求历史的后台任务。"""
    # 出站保活（环境变量 KEEPALIVE_URL 仅初始值，控制台可热改；
    # 未配置时不启动，零开销，见 keepalive.py）。
    try:
        await keepalive_service.start()
    except Exception as e:
        print(f"⚠️ [保活] 服务启动失败（不影响主服务）：{type(e).__name__} - {e}")

    # 默认口令告警已在 lifespan 开头的弱口令检查中输出（弱口令清单覆盖
    # "123456" 与 compose 占位口令 change-me-please），此处不再重复打印。

    # 启动时自动探测各 Key 归属的 GCP Project ID（location 钉定要用）。
    # 放后台任务里跑：探测走外网，绝不能阻塞服务启动。
    start_background_task(_probe_express_projects_on_startup())
    # 过期缓冲清理器（弱网续传用，见 resumable.py）
    start_background_task(resumable_store.sweeper_loop())
    start_background_task(app_state.failed_request_bodies.sweep())
    # Cookie 短期令牌自动续期（RotateCookies；默认开，控制台/设置 API 可关，
    # 见 cookie_refresh.py。失败只打日志，绝不影响生成流量。）
    try:
        import cookie_refresh

        if cookie_refresh.auto_refresh_enabled():
            print(
                f"🔄 [Cookie 续期] 已启用：每 {int(cookie_refresh.refresh_interval_seconds())} 秒"
                "调用 RotateCookies 续期短期令牌（SIDTS/SIDCC 族），长效凭证不受影响。"
            )
        start_background_task(cookie_refresh.refresh_loop())
    except Exception as e:
        print(f"⚠️ [Cookie 续期] 后台任务启动失败（不影响服务）：{type(e).__name__} - {e}")
    await history.start()
    request_registry.on_completed = history.submit


async def _shutdown(history: Any, request_registry: Any) -> None:
    """优雅停机：排空后台任务，再按依赖顺序关闭存储、保活、客户端与子进程。"""
    global _shutting_down
    _shutting_down = True
    app_state.failed_request_bodies.set_enabled(False)
    # 排空循环：单次快照会漏掉收尾期间新注册的任务（如正在断开的控制台
    # 请求触发的 Key 探测），逐轮取消直至集合清空（上限 5 轮防病态自续）。
    for _round in range(5):
        tasks = [t for t in list(_background_tasks) if not t.done()]
        for _t in tasks:
            if not _t.done():
                _t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if not any(not t.done() for t in _background_tasks):
            break
    await resumable_store.aclose()
    request_registry.on_completed = None
    await history.stop()
    await keepalive_service.stop()
    await close_models_refresh()
    await close_all_clients()
    await asyncio.to_thread(reset_image_clients)
    # 终止全部 sing-box 子进程（vless/vmess 等协议转换进程；
    # atexit 里还有一道兜底，这里保证 FastAPI 优雅停机时先收掉）。
    await asyncio.gather(asyncio.to_thread(singbox_manager.shutdown_all),
                         asyncio.to_thread(bridge_manager.shutdown_all), return_exceptions=True)
    # 排空 stdout 后台写线程（atexit 另有一道兜底；这里保证优雅停机
    # 时已入队的日志全部落盘后再退出）。
    from logger import shutdown_stdout_writer
    await asyncio.to_thread(shutdown_stdout_writer)
