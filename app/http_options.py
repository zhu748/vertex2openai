from typing import Optional
from google.genai import types
import config as app_config
from runtime_state import get_effective_proxy_url
from express_fingerprint import build_sdk_channel_overrides
from proxy_resolver import resolve_proxy_uri
from proxy_tls import build_httpx_proxy
from sdk_stream import capture_sdk_response


def _request_timeout(request):
    # The SDK passes timeout=None per request unless HttpOptions.timeout is set,
    # which would override a client's phase timeout. Apply phase limits after
    # that merge; this uses httpx's supported request event hook.
    request.extensions["timeout"] = {"connect": 30.0, "read": 600.0, "write": 60.0, "pool": 10.0}


async def _async_request_timeout(request):
    _request_timeout(request)


def get_http_options(
    base_url: Optional[str] = None,
    proxy_url: Optional[str] = None,
    *,
    sdk_labels: tuple[str, str] | None = None,
) -> Optional[types.HttpOptions]:
    """构造 google-genai HTTP 选项：代理、自定义证书、base_url 与请求头。

    代理分两级：
      - proxy_url=None → 跟随全局 get_effective_proxy_url()（控制台热改生效，
        环境变量 PROXY_URL 仅作初始值）；
      - proxy_url 显式传入 → 用它（Express 多账号场景：本次选中 Key 自己的
        代理，裁决见 runtime_state.get_effective_proxy_uri_for_key）。
    传入的是**原始 URI**：除 http/https/socks5/socks5h 外，还支持
    vless/vmess/trojan/ss/socks4/hysteria2/tuic 等分享链接——经
    proxy_resolver.resolve_proxy_uri() 转成 httpx 可消费的本地 socks5 URL
    （失败抛 ProxyResolveError，由调用方转成明确的 5xx 响应）。

    请求头指纹走 express_fingerprint.build_sdk_channel_overrides()：
    express_ua_profile != sdk 时注入接管 UA / x-goog-api-client（两个
    精确 SDK 标签齐全，SDK 的 append_library_version_headers 原样放行）；
    sdk 档案返回空 dict = 不注入，行为与历史版本一致。
    """
    raw_proxy = get_effective_proxy_url() if proxy_url is None else str(proxy_url or "").strip()
    # 空 / direct → ""（直连）；sing-box 系协议 → 本地 socks5；原生协议原样。
    resolved_proxy = resolve_proxy_uri(raw_proxy)

    client_args = {}
    if resolved_proxy:
        client_args["proxy"] = build_httpx_proxy(resolved_proxy, verify=app_config.SSL_CERT_FILE or True)
    if app_config.SSL_CERT_FILE:
        client_args["verify"] = app_config.SSL_CERT_FILE

    # Explicit network phase limits; the outer request deadline also bounds
    # repeated calls and streams which continually produce small chunks.
    import httpx
    client_args["timeout"] = httpx.Timeout(connect=30, read=600, write=60, pool=10)
    client_args["trust_env"] = False
    options = {"retry_options": types.HttpRetryOptions(attempts=1)}
    base_url = base_url or (app_config.VERTEX_BASE_URL or None)
    if base_url:
        options["base_url"] = base_url
    if client_args:
        options["client_args"] = dict(client_args, event_hooks={"request": [_request_timeout]})
        # 显式 transport 把 SDK 异步路径钉死在 httpx：运行环境一旦装有
        # aiohttp，google-genai 会自动改走 aiohttp 传输层，并把整个
        # async_client_args 原样展开传给 ClientSession.request(**kwargs)——
        # 其中的 timeout 与 SDK 自己显式传递的 timeout 形参直接冲突抛
        # TypeError；trust_env / event_hooks 也不是合法的 aiohttp request
        # 参数。基础 transport 显式携带同一套证书与 trust_env 语义
        # （client 级 verify 只作用于默认/代理 transport，显式 transport
        # 存在时会被忽略），确保有无 aiohttp 行为完全一致。
        async_transport = httpx.AsyncHTTPTransport(
            verify=client_args.get("verify", True), trust_env=False
        )
        options["async_client_args"] = dict(
            client_args,
            transport=async_transport,
            event_hooks={"request": [_async_request_timeout], "response": [capture_sdk_response]},
        )

    headers_override = build_sdk_channel_overrides(sdk_labels)
    if headers_override:
        options["headers"] = headers_override

    return types.HttpOptions(**options) if options else None
