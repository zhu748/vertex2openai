import re
from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict
from credential_config import parse_cookie_records, parse_key_records
from proxy_config import parse_proxy_list

# 出厂默认口令：定义成常量供启动告警比对（lifecycle.py）。
DEFAULT_API_KEY = "123456"

# 秒级超时类设置的全局硬上限（first_reply_timeout_seconds /
# resumable_disconnect_grace_seconds / request_timeout_seconds 共用）。
# settings_validation 的保存校验、first_reply / resumable 的运行时钳位
# 均引用本常量（2026-11 审查收敛：此前三处平行写 7200）。
MAX_TIMEOUT_SECONDS = 7200.0

# Valid settings values; checking a label must not initialize the SDK or runtime state.
EXPRESS_UA_PROFILES = ("sdk", "node", "gcloud", "custom")
MAX_EXPRESS_BACKUP_LOCATIONS = 8
_EXPRESS_REGION = re.compile(r"(?:global|[a-z]+(?:-[a-z]+)+[0-9]+)", re.ASCII)


def express_location_is_valid(value) -> bool:
    return isinstance(value, str) and len(value) <= 48 and _EXPRESS_REGION.fullmatch(value) is not None


class AppSettings(BaseSettings):
    # 默认口令仅限本机体验；生产/公网部署必须用环境变量覆盖（启动时若
    # 仍在用默认值会直接拒绝启动，见 lifecycle.py）。
    API_KEY: str = DEFAULT_API_KEY
    # 控制台管理口令（可选，SEC-P1-2）：与 API_KEY 分离，避免「把兼容端点
    # Key 分享给朋友 = 交出控制台（可导出完整 Google Cookie）」。
    # 留空 = 回退用 API_KEY 登录控制台（过渡期兼容旧部署）。
    ADMIN_PASSWORD: Optional[str] = None
    VERTEX_EXPRESS_API_KEY: Optional[str] = None
    VERTEX_EXPRESS_API_KEYS: Optional[str] = None  # JSON records or comma/newline-separated "key" / "key,proxy" entries
    UPSTREAM_MODE: Optional[str] = None  # api_key | web_proxy | mixed; inferred on first boot
    FAKE_STREAMING: bool = False
    FAKE_STREAMING_INTERVAL: float = 1.0
    MODELS_CONFIG_URL: str = ""
    ROUNDROBIN: bool = False
    SAFETY_SCORE: bool = False
    GEMINI_STRICT_THOUGHT_SIGNATURES: bool = False
    # 出站代理（全局默认）：支持 http:// https:// socks5:// socks5h:// 原生协议，
    # 以及 vless:// vmess:// trojan:// ss:// socks4:// hysteria2:// tuic:// 等分享链接
    # （经内置 sing-box 转成本地 socks5，见 app/proxy_resolver.py）。
    # 环境变量是全局初始值，控制台保存后以控制台为准；每个 Key / Cookie 还可
    # 单独设置有序代理列表，按需关闭向全局回退；填 direct 则强制直连。
    # sing-box 可执行文件可用环境变量 SINGBOX_BIN 指定；空闲实例回收间隔
    # 用 SINGBOX_IDLE_MINUTES（默认 30，0 = 不回收）。
    PROXY_URL: Optional[str] = None
    PROXY_URLS: Optional[str] = None  # ordered JSON array or one proxy per line
    SSL_CERT_FILE: Optional[str] = None
    # 出站保活（见 keepalive.py）：定期 GET 该 URL，留空 = 不启动。
    # 典型用法：填自己的 https://域名/healthz，防止免费托管平台冻结闲置实例。
    KEEPALIVE_URL: str = ""
    KEEPALIVE_INTERVAL: int = 60  # 秒，下限 5（见 keepalive._MIN_INTERVAL_SECONDS）
    # 标准（Express）模式的上游 base_url 覆盖。留空 = 用 SDK 默认（全局端点）。
    # 仅在确有需要时使用；要钉住 location 请用控制台的
    # express_location（见 DEFAULT_SETTINGS）+「通道与凭证」里的 Project ID，不要动这个。
    VERTEX_BASE_URL: Optional[str] = None

    # Cookie direct mode settings (Recommended for cloud deployments like Render)
    GOOGLE_COOKIE: Optional[str] = None         # Google Cookie string; one account per line, each optionally "cookie,proxy"
    GOOGLE_COOKIES: Optional[str] = None        # JSON records (cookie + project_id + proxies) or per-line "cookie" / "cookie,proxy"
    GOOGLE_PROJECT_ID: Optional[str] = None     # Google Cloud Project ID
    GOOGLE_PROJECT_IDS: Optional[str] = None    # optional positional projects for Cookie strings
    EXPERIMENT_FLAGS: Optional[str] = None      # experimentFlagsBinary (optional; paste from a console request if needed)

    # Anti-truncation alignment settings (aligned with ken050210/vertex-streaming-anti-truncation)
    ANTI_TRUNCATION_TRANSPORT_TOOL_NAME: Optional[str] = None
    TRANSPORT_TOOL_NAME: Optional[str] = None
    ANTI_TRUNCATION_MEOW_COMPAT: Optional[bool] = None
    MEOW_COMPAT: Optional[bool] = None
    ANTI_TRUNCATION_TAG_STOP: Optional[bool] = None
    TAG_STOP: Optional[bool] = None
    ANTI_TRUNCATION_STOP_TAG: Optional[str] = None
    STOP_TAG: Optional[str] = None
    ANTI_TRUNCATION_STOP_COUNT: Optional[int] = None
    STOP_COUNT: Optional[int] = None
    ANTI_TRUNCATION_STOP_EXEMPT_TAG: Optional[str] = None
    STOP_EXEMPT_TAG: Optional[str] = None
    ANTI_TRUNCATION_STOP_USAGE_WAIT: Optional[str] = None
    STOP_USAGE_WAIT: Optional[str] = None

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


_settings = AppSettings()

API_KEY = _settings.API_KEY
GEMINI_STRICT_THOUGHT_SIGNATURES = _settings.GEMINI_STRICT_THOUGHT_SIGNATURES

# 控制台登录口令（SEC-P1-2）：设置后控制台登录 / Cookie reveal 二次验证
# 均用它，与 API_KEY（仅生成端点鉴权）解耦；未设置时回退 API_KEY。
ADMIN_PASSWORD = _settings.ADMIN_PASSWORD

ENV_EXPRESS_KEYS = parse_key_records(_settings.VERTEX_EXPRESS_API_KEYS
                                   if _settings.VERTEX_EXPRESS_API_KEYS is not None
                                   else _settings.VERTEX_EXPRESS_API_KEY)

FAKE_STREAMING_ENABLED = _settings.FAKE_STREAMING
FAKE_STREAMING_INTERVAL_SECONDS = _settings.FAKE_STREAMING_INTERVAL
MODELS_CONFIG_URL = _settings.MODELS_CONFIG_URL
ROUNDROBIN = _settings.ROUNDROBIN
SAFETY_SCORE = _settings.SAFETY_SCORE
PROXY_URL = _settings.PROXY_URL
PROXY_URLS = _settings.PROXY_URLS
INITIAL_PROXY_URLS = parse_proxy_list(PROXY_URLS if PROXY_URLS is not None else PROXY_URL)
SSL_CERT_FILE = _settings.SSL_CERT_FILE
VERTEX_BASE_URL = _settings.VERTEX_BASE_URL
KEEPALIVE_URL = _settings.KEEPALIVE_URL
KEEPALIVE_INTERVAL_SECONDS = _settings.KEEPALIVE_INTERVAL

ANTI_TRUNCATION_TRANSPORT_TOOL_NAME = (
    _settings.ANTI_TRUNCATION_TRANSPORT_TOOL_NAME
    if _settings.ANTI_TRUNCATION_TRANSPORT_TOOL_NAME is not None
    else (_settings.TRANSPORT_TOOL_NAME or "")
).strip()
ANTI_TRUNCATION_MEOW_COMPAT = bool(
    _settings.ANTI_TRUNCATION_MEOW_COMPAT
    if _settings.ANTI_TRUNCATION_MEOW_COMPAT is not None
    else (_settings.MEOW_COMPAT or False)
)
ANTI_TRUNCATION_TAG_STOP = bool(
    _settings.ANTI_TRUNCATION_TAG_STOP
    if _settings.ANTI_TRUNCATION_TAG_STOP is not None
    else (_settings.TAG_STOP or False)
)
ANTI_TRUNCATION_STOP_TAG = (
    _settings.ANTI_TRUNCATION_STOP_TAG
    if _settings.ANTI_TRUNCATION_STOP_TAG is not None
    else (_settings.STOP_TAG or "tucao")
).strip() or "tucao"
_raw_stop_count = (
    _settings.ANTI_TRUNCATION_STOP_COUNT
    if _settings.ANTI_TRUNCATION_STOP_COUNT is not None
    else _settings.STOP_COUNT
)
ANTI_TRUNCATION_STOP_COUNT = _raw_stop_count if isinstance(_raw_stop_count, int) and 1 <= _raw_stop_count <= 1000 else 2
ANTI_TRUNCATION_STOP_EXEMPT_TAG = (
    _settings.ANTI_TRUNCATION_STOP_EXEMPT_TAG
    if _settings.ANTI_TRUNCATION_STOP_EXEMPT_TAG is not None
    else (_settings.STOP_EXEMPT_TAG or "")
).strip()
_raw_stop_wait = (
    _settings.ANTI_TRUNCATION_STOP_USAGE_WAIT
    if _settings.ANTI_TRUNCATION_STOP_USAGE_WAIT is not None
    else (_settings.STOP_USAGE_WAIT or "immediate")
).strip()
ANTI_TRUNCATION_STOP_USAGE_WAIT = _raw_stop_wait if _raw_stop_wait in ("immediate", "250ms", "natural") else "immediate"

GOOGLE_COOKIE = _settings.GOOGLE_COOKIE
GOOGLE_COOKIES = _settings.GOOGLE_COOKIES
GOOGLE_PROJECT_ID = _settings.GOOGLE_PROJECT_ID
EXPERIMENT_FLAGS = _settings.EXPERIMENT_FLAGS
ENV_COOKIE_ACCOUNTS = parse_cookie_records(
    _settings.GOOGLE_COOKIES if _settings.GOOGLE_COOKIES is not None else GOOGLE_COOKIE,
    GOOGLE_PROJECT_ID or "", _settings.GOOGLE_PROJECT_IDS or "")


def initial_cookie_accounts(legacy_default_project: str) -> list:
    """Use the persisted default only for legacy singular input without positional IDs."""
    if GOOGLE_COOKIES is None and GOOGLE_COOKIE and not _settings.GOOGLE_PROJECT_IDS:
        return parse_cookie_records(GOOGLE_COOKIE, legacy_default_project)
    return ENV_COOKIE_ACCOUNTS


UPSTREAM_MODE = _settings.UPSTREAM_MODE or (
    "mixed" if ENV_EXPRESS_KEYS and ENV_COOKIE_ACCOUNTS else
    "web_proxy" if ENV_COOKIE_ACCOUNTS else "api_key")
if UPSTREAM_MODE not in ("api_key", "web_proxy", "mixed"):
    raise ValueError("UPSTREAM_MODE 必须是 api_key、web_proxy 或 mixed。")


# ============================================================
# 控制台可调的运行时默认值（可在大盘热更新，持久化到 web_state.json）
# 优先级：单次请求 > 控制台设置(这些值) > 代码内置兜底
# 环境变量仅作为“初始值”。
# ============================================================
DEFAULT_SETTINGS = {
    # 仅模型专属有效：控制发布哪些抗截断后缀；普通名称始终不启用。
    "anti_truncation_mode": "off",        # off | nonstream | stream | both
    # 抗截断传输与标签截停（对齐 ken050210/vertex-streaming-anti-truncation）
    "anti_truncation_transport_tool_name": ANTI_TRUNCATION_TRANSPORT_TOOL_NAME,
    "anti_truncation_meow_compat": ANTI_TRUNCATION_MEOW_COMPAT,
    "anti_truncation_tag_stop": ANTI_TRUNCATION_TAG_STOP,
    "anti_truncation_stop_tag": ANTI_TRUNCATION_STOP_TAG,
    "anti_truncation_stop_count": ANTI_TRUNCATION_STOP_COUNT,
    "anti_truncation_stop_exempt_tag": ANTI_TRUNCATION_STOP_EXEMPT_TAG,
    "anti_truncation_stop_usage_wait": ANTI_TRUNCATION_STOP_USAGE_WAIT,
    # 思考
    "thinking_g3_level": "",              # 空=按模型各自默认(3.6-flash=medium/pro=high/flash-lite=minimal/4-neon·4-hydrogen=high)；也可强制 minimal|low|medium|high|xhigh（xhigh 仅 4 Neon/Hydrogen，其余模型就近压到 high）
    # 生图
    "image_size": "4K",                   # 默认分辨率: 512|1K|2K|4K（按模型白名单校验）
    "image_aspect_ratio": "",             # 默认宽高比, ""=自动
    # 采样默认（客户端未显式传时使用；None=不注入）
    "default_temperature": None,
    "default_top_p": None,
    "default_max_tokens": None,
    # 输入图片压缩
    "img_compress_enabled": True,
    "img_compress_max_dim": 1536,
    "img_compress_max_mb": 1.5,
    "img_compress_quality": 85,
    # 重试
    # 语义：retry_max = 失败后的**重试**次数，总请求次数 = retry_max + 1。
    # 两条通道统一走 retry_policy.get_retry_settings() 读取（retry_max 钳位 0–50）。
    # 重试间隔为**固定值 + 抖动**（不再随次数指数放大）：实际等待在
    # [retry_backoff_seconds - retry_jitter_seconds/2,
    #  retry_backoff_seconds + retry_jitter_seconds/2] 内均匀采样；
    # 上游 Retry-After 更短时采纳其提示，更长时钳位到该窗口上限。
    "retry_max": 10,
    "retry_backoff_seconds": 5.0,
    "retry_jitter_seconds": 1.0,
    # 重试间隔模式：fixed（默认）= 固定间隔 + 抖动，与「每次重试换凭证」语义匹配；
    # exponential = 按 2^attempt 放大并封顶 120 秒——单凭证场景配额按分钟窗口限流时，
    # 长蹲守的成功率更高（对齐旧版行为，按需开启）。
    "retry_backoff_mode": "fixed",
    # 跨通道兜底（对齐上游 bad-woman/vertex2openai）：主通道在未输出内容前
    # 遇 429/401/403/5xx 失败时，切换另一通道（Express ↔ Cookie）接力。
    # 默认关闭，保存另一类凭证不应改变单一模式的默认行为；可显式开启。
    "cross_channel_fallback": False,
    "first_reply_timeout_seconds": 0.0,  # 每次上游尝试等待模型首回复；0=关闭（默认关闭，永不因首回复超时断开），可按模型覆盖
    # 开关（初始值取环境变量）
    "fake_streaming": FAKE_STREAMING_ENABLED,
    "fake_streaming_interval": FAKE_STREAMING_INTERVAL_SECONDS,
    "roundrobin": ROUNDROBIN,
    "safety_score": SAFETY_SCORE,
    # 预填充兼容模式: smart|keep_turn|minimal|off
    # 默认 smart。两种模式的优劣**取决于预填充的结尾形态**，用某真实酒馆预设
    # （预填充为一段完整句子 + 一个未闭合的思维链开标签）实测 gemini-3.6-flash × 3：
    #   smart      重复开标签 0/3，思考语言正确 3/3   ← 真实预设的常见形态
    #   keep_turn  重复开标签 3/3，思考语言正确 2/3
    # 真实预设的预填充多以完整句子收尾（"…¡Allá voy!"），keep_turn 追加的 user
    # 推动语会让模型当成新一轮，把开标签又写一遍；而该重复**去重逻辑抓不到**
    # （预填充结尾与输出开头无重叠），最终输出里出现两个开标签，破坏前端正则。
    # 仅当预填充停在半截 token（如 "<thinking>\n1."）时 keep_turn 才更优——
    # 那种情况下 smart 会跑题且丢格式（合成用例实测 0/3）。
    "prefill_mode": "smart",
    # 预填充触发时压制原生思考（“卡思维链”核心开关）：
    # 转译：已识别预填充时，最低合法档优先于请求和控制台档位，并请求隐藏思考。
    # 2.5 文本模型在转译路径不生成 thinkingConfig。
    "prefill_suppress_thinking": True,
    # 原生思考控制（酒馆预设“卡原生思维链”核心）：
    #   request = 跟随前端 reasoning_effort（默认）
    #   off     = 关闭原生思考：压到该模型最低档 + 忽略前端 effort + 不回传思考
    #             （Studio/batchGraphql 忽略 includeThoughts，故 Cookie 通道会在响应侧剥离思考块）
    #   console = 忽略前端 effort，强制用控制台/该模型专属档位
    "native_thinking_mode": "request",
    # —— 以下两个为上一版布尔开关，保留仅作向后兼容（新 UI 用 native_thinking_mode）——
    "thinking_force_console": False,
    "hide_thoughts": False,
    # smart 模式续写指令模板（留空=用内置默认；预填充文本会自动附在模板之后）
    "prefill_instruction": "",
    # 出站参数调试：打印两条通道实际发出的 generationConfig / thinkingConfig。
    # 实机验证思考档位、采样裁剪是否生效时必开。
    # （旧键名 cookie_debug 保留为别名，只作用于 Cookie 通道的额外诊断）
    "debug_outbound": False,
    "debug_failed_request_body": False,
    "cookie_debug": False,
    # Cookie 通道结构化输出（response_format.json_object / json_schema）：
    # 默认关 = 保持显式 400 拒绝。batchGraphql 的 generationConfig 输入类型
    # 是否接受 responseMimeType/responseSchema 属私有协议、离线不可验证——
    # 开启前先跑 scripts/probe_cookie_structured_output.py 真机探测；
    # 探测通过后在控制台打开本开关。转换链：sanitize_for_gemini（严格方言
    # 净化）→ _cookie_ui_schema（Studio 私有 UI Schema，与工具参数同路径）。
    "cookie_structured_output": False,
    # usage 估算（默认关）：batchGraphql 私有接口不回传 usageMetadata，OpenAI 响应的
    # usage 恒为 0。开启后在上游未回传时按字符粗估（ASCII 4 字符≈1 token、CJK 1 字≈1
    # token），并在 usage 里附带 "estimated": true 供客户端区分。
    "usage_estimation": False,
    # 生图请求是否下发 system_instruction（默认关，保持既有行为）。
    # 官方未禁止生图模型使用系统指令，但旧代码一直剥离；打开前请先真机验证目标模型。
    "image_system_instruction": False,
    # 轻量前端（RikkaHub 等）注入：留空 = 不启用，酒馆用户不受影响。
    # 这两项解决的是"前端本身没有预设系统"的场景，见 prefill.apply_console_injection。
    "inject_system_instruction": "",
    "inject_prefill": "",
    # 生图模型是否也注入预填充。实测预填充对生图有很强的引导力
    # （同一句"画一只猫"：无预填充→彩色写实照片；预填充承诺"纯黑白钢笔线稿"→真的输出线稿），
    # 但角色扮演用的预填充落到生图请求上会让模型改吐文本，故默认关、按需开。
    "inject_prefill_for_image": False,
    # 采样参数处理：auto=按版本自动判定 / deprecated=强制剥离 / allowed=强制保留。
    # 给"新出的模型版本号更小但已废弃采样"这类情况留的手动出口，免于改代码。
    "sampling_policy": "auto",
    # 思维链守卫（默认开）：预填充停在未闭合的思维链开标签时（标签名由各人预设决定，
    # 代理只按"未闭合"这一形状识别，不预设任何具体标签名），
    # 在续写指令末尾追加一条硬性要求——先写完思维链再闭合标签、然后才写正文。
    # 背景：预填充只把话头停在开标签上，没有任何一句话要求模型"必须先完成思考"，
    # 实测模型经常跳过思考直接写正文，前端正则于是抓不到思维链（多数情况没有思维链）。
    "prefill_cot_guard": True,
    # 请求监控诊断粒度（PRF-P1-4，默认全量）：true = 帧载荷逐帧检查
    # （内容字符数/工具调用/finish_reason/usage/首回复里程碑）；false = 只
    # 保留字节数与帧数计数，跳过 json.loads 与逐字段检查——高并发大帧
    # 场景可关掉这层「隐形税」（每帧约 15-30µs × 双观察者）。
    "request_diagnostics": True,
    # ===== 标准（Express）模式的 location 钉定（实测有效，见 README“标准模式的 location”）=====
    # 背景：只发裸模型名时，请求走 express 端点格式
    #   https://aiplatform.googleapis.com/v1/publishers/google/models/{model}:generateContent
    # location 由 Google 后端自行路由，可能落到该模型**不提供服务**的区域并 404
    #   （实测 gemini-2.5-pro 被路由到 asia-southeast1 → 404 not found）。
    # 改发带项目与区域的完整资源路径后同一模型 200 正常：
    #   projects/{project}/locations/{location}/publishers/google/models/{model}
    # express_location 留空 = 保持旧行为（裸模型名）；填 global（推荐）或某区域即启用钉定。
    # 项目 ID 直接取「通道与凭证」里填的那个（或环境变量 GOOGLE_PROJECT_ID）——
    # 一个人通常只有一个 Express 项目，没必要再单独配一份。
    # ⚠️ 项目必须是该 API Key 有权且已开启计费的项目，否则 403（实测换成别的项目会
    #    "requires billing to be enabled"）。
    # 默认 global：多数 Gemini 模型只在 global 提供（如 gemini-2.5-pro），
    # 让后端自选区域会偶发 404。留空 = 回到"后端自选"的旧行为。
    # 钉定失败（项目不匹配/该区域无此模型）会自动退回裸模型名重试一次，见
    # express_endpoint.is_location_pin_failure —— 所以这个默认值不会把任何人变糟。
    "express_location": "global",
    "express_location_fallback_enabled": False,
    "express_location_fallbacks": [],
    # ===== 出站代理（网络出口，控制台「通道与凭证」页可热改）=====
    # 初始值取环境变量 PROXY_URL；此后以控制台保存的值为准（持久化到 web_state.json）。
    # 支持：标准 URL（http://user:pass@host:port / socks5://host:port 等），
    # 以及 vless:// vmess:// trojan:// ss:// socks4:// hysteria2:// tuic:// 分享链接
    # （经 sing-box 转本地 socks5，详见 app/proxy_resolver.py）。
    # 清空 = 直连上游。两条通道共用有序全局列表，每个账号可另设专属列表。
    "proxy_url": INITIAL_PROXY_URLS[0] if INITIAL_PROXY_URLS else "",  # legacy first-entry alias
    "proxy_urls": INITIAL_PROXY_URLS,
    # ===== Cookie 通道 TLS/浏览器指纹伪装（curl_cffi，热开关）=====
    # off = 关闭（回退 httpx 原始行为）；chrome（默认）/ edge / safari / firefox / safari_ios
    # = 用 curl_cffi 伪装成真实浏览器的 TLS 指纹，并补齐 UA / sec-ch-ua / sec-fetch 等浏览器头。
    # batchGraphql 是 Cloud Console 前端接口，Python TLS 指纹 + 无 UA 的裸请求极易被风控识别。
    "cookie_impersonate": "chrome",
    # ===== Cookie 通道协议参数热更新（防 Google 轮换 querySignature 全线瘫痪）=====
    # 2026-10-04 Google 作废过一次硬编码签名（QUERY_SIGNATURE_NOT_FOUND 全线空回复），
    # 当时只能改代码重建镜像。现支持控制台热改覆盖内置值，失效时抓包粘贴即恢复：
    #   cookie_query_signature：batchGraphql 的 querySignature（F12 抓 Cloud Console
    #     前端 batchGraphql 请求的 Payload）；留空 = 用下方 cookie_auth 内置默认。
    #   cookie_client_version：requestContext.clientVersion（Console 前端版本号）；留空 = 内置。
    #   cookie_authuser：x-goog-authuser 头。浏览器多账号登录、导出 Cookie 的不是
    #     默认账号（authuser=1/2...）时按需修改；默认 0。
    "cookie_query_signature": "",
    "cookie_client_version": "",
    "cookie_authuser": "0",
    # ===== Cookie 短期令牌自动续期（RotateCookies，见 cookie_refresh.py）=====
    # 默认开启，按账号定期调用 accounts.google.com/RotateCookies（与浏览器同一
    # 续期端点，实测节奏约 600s 一轮），把响应 Set-Cookie 下发的短期令牌
    # （__Secure-1/3PSIDTS、SIDCC 族等）合并回存储的 Cookie 并原子落盘。
    # 只要账号会话未被登出/改密，Cookie 可长期保活，不再隔几天手动重抓。
    # 长效凭证（SID/SAPISID/OSID 族）绝不会被改动；失败不影响生成流量。
    "cookie_auto_refresh": True,
    "cookie_refresh_interval_seconds": 600,   # 下限 300（见 settings_validation 数值范围）
    # ===== Express API Key 通道请求头指纹（热改，见 express_fingerprint.py）=====
    # SDK 通道 TLS 栈换不了（google-genai 强依赖 httpx），但请求头可完整接管：
    #   sdk（默认）= 官方 Python genai SDK 原生形态（SDK 自动管理，零改动）
    #   node       = 官方 Node.js SDK 形态（gl-node/22 LTS，JS 生态调用量最大）
    #   gcloud     = gcloud CLI 形态（gcloud/command/gccl 标签）
    #   custom     = 自定义串（express_ua_custom，支持 {sdk} {python} {node} 占位符）
    # 同时作用于所有裸 httpx 出站点（Gemini 原生透传 / Key 探测 / 模型配置 /
    # 代理测试），消除 python-httpx UA 与「vertex2openai-passthrough」自曝标签。
    "express_ua_profile": "sdk",
    "express_ua_custom": "",
    # 弱网可靠传输（见 resumable.py）：服务端响应缓冲 + 序列号事件 + 断线重放/分片轮询。
    # 上游由后台泵读取，与前端连接解绑；受执行期限、续传窗口和容量预算约束。
    "resumable_enabled": True,            # 总开关；关掉则回到原有直通行为
    "resumable_ttl_seconds": 1800,        # 已完成的缓冲保留时长（秒），超时清掉
    # PRF-P2-6：已完整交付且无显式幂等键的缓冲的短保留窗口——这类缓冲
    # 在 mark_delivered 语义下不会被重放，钉满完整 TTL 只拉高稳态 RSS。
    "resumable_delivered_ttl_seconds": 120,
    "resumable_disconnect_grace_seconds": 10.0,  # 最后客户端断开后，相同请求可复用的窗口
    "resumable_max_streams": 200,         # 缓冲总数上限，超限淘汰最旧的已完成缓冲
    "resumable_max_buffer_mb": 64,       # 单次回复的编码字节上限
    "resumable_max_total_mb": 256,       # 全部已登记副本的编码字节预算
    "request_timeout_seconds": 1800,    # 一轮准备、重试及读取的总期限
    "upstream_max_concurrency": 32,     # 后台任务也占用生成名额；满时明确返回 503
    # ===== 生图内存治理（512MB 小容器适配，2026-11 第二轮）=====
    # 4K 生图 base64 单张 13-40MB，转换链峰值 +150~200MB；两项默认在
    # Render 免费档（512MB）上以「先活命」为优先：
    "image_max_concurrency": 1,        # 生图串行，避免小内存实例叠加两张 4K（控制台可调）
    # 生图流是否进续传缓冲：默认关（一张 4K 图 25MB+ 在 resumable store
    # 里驻留 TTL 30 分钟，叠加转换链足以 OOMKill）；内存充裕的部署打开
    # 可恢复生图断线重连
    "resumable_image_streams": False,
    # ===== 出站保活（见 keepalive.py）=====
    # 定期 GET 这个 URL：保活自身部署（填自己的 /healthz）或驱动外部监控。
    # 环境变量仅作初始值，控制台「运行设置」页可热改；留空 = 不启动。
    "keepalive_url": KEEPALIVE_URL,
    "keepalive_interval": KEEPALIVE_INTERVAL_SECONDS,
    # SEC-P2-6：允许私网/环回保活目标。默认拒绝——被劫持的控制台会话可
    # 借保活任务对内网管理面稳定重放 GET 并经 SSE 日志回读状态码（探测
    # oracle）；「自我保活」（127.0.0.1）与内网监控用户需显式开启。
    "keepalive_allow_private": False,
    # SEC-P3-6：允许代理连通性测试使用内网代理地址。默认拒绝（同上探测
    # 风险，错误分类与延迟差异可区分内网端口状态）；确需测试内网节点时开启。
    "proxy_test_allow_private": False,
    # 按模型单独保存的参数覆盖：{ "模型ID": { 键: 值, ... } }
    # 仅覆盖“与模型相关”的参数（见 PER_MODEL_KEYS）；优先级 请求 > 模型专属 > 全局 > 内置。
    # 内置模型默认（非演示条目，用户决策 2026-11-12）：默认仅 gemini-3.5-flash-lite
    # 开启抗截断（both），其余模型一律默认 off，可在控制台按模型逐个开启；
    # 用户可按模型覆盖为 off，清空保存值后回落到这里的内置默认，属预期设计
    # （控制台“重置回内置默认”的回退语义同样指向此处；test_anti_truncation
    # 断言该默认集合）。
    "model_overrides": {
        "gemini-3.5-flash-lite": {"anti_truncation_mode": "both"},
    },
}

# 允许按模型单独保存（覆盖全局默认）的参数键。
# 其余为基础设施级（图压缩/重试/假流式/预填充/安全分/调试等），保持全局唯一。
PER_MODEL_KEYS = [
    "first_reply_timeout_seconds",
    "anti_truncation_mode",
    "anti_truncation_transport_tool_name",
    "anti_truncation_meow_compat",
    "anti_truncation_tag_stop",
    "anti_truncation_stop_tag",
    "anti_truncation_stop_count",
    "anti_truncation_stop_exempt_tag",
    "anti_truncation_stop_usage_wait",
    "native_thinking_mode",
    "thinking_g3_level",
    "image_size",
    "image_aspect_ratio",
    "default_temperature",
    "default_top_p",
    "default_max_tokens",
    # 注入项按模型区分很常见：只给跑角色扮演的模型开，问答模型保持干净。
    "inject_system_instruction",
    "inject_prefill",
    # 续写指令也必须能按模型分开：文本模型要"接着往下写"，生图模型要"直接输出图片"，
    # 只有一份全局模板时，为文本调好的那句会让生图吐字符画。
    "prefill_instruction",
    # 这两个本就是"针对生图模型"的开关，作用域却是全局，用户按模型保存会落空。
    "image_system_instruction",
    "inject_prefill_for_image",
    "sampling_policy",
    # 思维链守卫按模型分开很自然：只给跑角色扮演预设的模型开。
    "prefill_cot_guard",
]


# ============================================================
# QUA-P2-7（2026-11 审查收敛）：运行时环境变量的集中读取层
# ============================================================
# 此前 STATE_DIR 默认值「.」在 4 个文件各写一遍，SINGBOX_* / PROXY_BRIDGE_*
# / IMAGE_* 等运行时开关散落在使用点——环境变量清单没有单点可见性，改名
# 或调整解析口径时只能全仓搜索；同一变量在两处口径不一致（如
# FORCE_SECURE_COOKIE 曾在 lifecycle 按「非空即真」、在 console_auth 按
# 布尔字面量解析）也无从察觉。本层统一「读环境 + 默认值 + 解析口径」；
# 业务语义（钳位范围、缓存、开关组合）留在使用方。AppSettings（pydantic）
# 已有的声明式清单不迁移。
# 布尔口径统一为 1/true/yes/on（大小写与首尾空白不敏感）。

import os


def env_raw(name: str) -> str:
    """读取环境变量原值；未设置返回空串（与「设置为空串」不区分）。"""
    return os.environ.get(name, "")


def env_str(name: str, default: str = "") -> str:
    """读取去首尾空白的非空字符串；未设置/空白返回 default。"""
    value = os.environ.get(name)
    if value is None or not value.strip():
        return default
    return value.strip()


def env_flag(name: str) -> bool:
    """布尔开关：仅 1/true/yes/on（大小写与首尾空白不敏感）视为开。"""
    return env_raw(name).strip().lower() in ("1", "true", "yes", "on")


def env_int(name: str, default: int) -> int:
    """整数环境变量；未设置/非法返回 default（使用方自行钳位）。"""
    try:
        return int(env_raw(name))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    """浮点环境变量；未设置/非法返回 default（使用方自行钳位）。"""
    try:
        return float(env_raw(name))
    except ValueError:
        return default


def state_dir() -> str:
    """持久化状态根目录（web_state.json / 生图目录 / sing-box / 桥接套接字）。

    默认「.」= 进程启动时的工作目录；显式设为空串时同样回落「.」
    （空路径在 makedirs/abspath 上只会制造难排查的相对路径事故）。
    """
    return env_raw("STATE_DIR").strip() or "."
