"""共享重试配置、可重试性判断、等待与断连检测。"""

import asyncio
from datetime import UTC
from email.utils import parsedate_to_datetime
import math
import random
import re
import time
from typing import Optional, TypeVar

import httpx
from google.genai.errors import APIError
from curl_cffi.requests.exceptions import ConnectionError as CurlConnectionError, Timeout as CurlTimeout

import config as app_config
from response_validation import AntiTruncationError, IncompleteResponseError
from generation_policy import generation_setting, retry_settings_snapshot
from runtime_state import app_state
from upstream_errors import error_status
from request_tracking import retry_expedited, retry_wait

Number = TypeVar("Number", int, float)

# 文本里的状态码标记：左右数字边界防止 "429" 误中 "4292" / "42912ms"。
_STATUS_IN_TEXT_RE = re.compile(r"(?<![0-9])(429|500|502|503|504)(?![0-9])")

# 可重试错误的文本关键词（Express / Cookie 两条通道共用一套口径，防两份列表漂移；
# Cookie 通道的 _is_retryable_error 直接引用，不再自带一份）。
# 2026-10 对齐上游 bad-woman/vertex2openai：补充网络截断与服务端 5xx 文本短语——
# 异常被上层包装成普通 Exception/字符串后类型信息丢失（httpx.RemoteProtocolError 等
# isinstance 白名单失效），文本匹配是最后一道防线；上游实测缺失这两个短语时
# "peer closed connection without sending complete message body (incomplete chunked read)"
# 被包装后不会重试。
RETRYABLE_MARKERS = (
    "too many requests",
    "quota",
    "resource exhausted",
    "resource_exhausted",
    "try again later",
    "rate limit",
    "overloaded",
    "temporarily unavailable",
    "service unavailable",
    "internal error",
    "internal server error",
    "backend error",
    "deadline_exceeded",
    "deadline exceeded",
    "timed out",
    "timeout",
    # —— 上游补充：网络层截断 / 连接异常文本 ——
    "remoteprotocolerror",
    "connecterror",
    "readerror",
    "writeerror",
    "proxyerror",
    "pooltimeout",
    "server disconnected",
    "connection reset",
    "incomplete chunked read",
    "peer closed connection",
)

# 坏凭证（鉴权失效 / 项目欠费 / 账号停用）的文本特征：命中后本轮请求内
# 隔离该凭证并切换下一个，不再浪费重试预算（对齐上游
# is_express_auth_or_billing_error，同时适用于 Express Key 与 Cookie 通道）。
AUTH_OR_BILLING_MARKERS = (
    "api_key_invalid",
    "api key not valid",
    "unauthenticated",
    "permission_denied",
    "requires billing",
    "billing to be enabled",
    "account_suspended",
    "consumer_invalid",
)


def _retry_setting(settings: dict, key: str, number_type: type[Number], maximum: Number) -> Number:
    default = app_config.DEFAULT_SETTINGS[key]
    try:
        value = number_type(settings.get(key, default))
    except (TypeError, ValueError, OverflowError):
        value = number_type(default)
    if isinstance(value, float) and not math.isfinite(value):
        value = number_type(default)
    return max(number_type(0), min(maximum, value))


def get_retry_settings() -> tuple[int, float, float]:
    """读取有界重试预算、固定间隔与抖动；异常旧值回退到内置默认。

    retry_max 表示失败后的重试次数，总尝试次数为 retry_max + 1。
    """
    settings = retry_settings_snapshot(app_state)
    return (
        _retry_setting(settings, "retry_max", int, 50),
        _retry_setting(settings, "retry_backoff_seconds", float, 120.0),
        _retry_setting(settings, "retry_jitter_seconds", float, 60.0),
    )


def is_retryable_status(code: int) -> bool:
    # 白名单收敛（2026-11 C-4）：501 Not Implemented / 505 HTTP Version Not
    # Supported 等确定性 5xx 重试必然得到相同结果，只会烧重试预算（默认
    # 10 次 × 退避）；429 与「可能自愈」的 5xx（500/502/503/504）才值得重试。
    return code in (429, 500, 502, 503, 504)


def is_retryable_message(error_msg: str) -> bool:
    """纯文本可重试性判断：状态码标记（带数字边界）或关键词任一命中。"""
    lower = (error_msg or "").lower()
    if _STATUS_IN_TEXT_RE.search(lower):
        return True
    return any(marker in lower for marker in RETRYABLE_MARKERS)


def _retry_status(error: object) -> int | None:
    """Distinguish an SDK-rejected HTTP success/redirect from an untyped adapter failure."""
    code = error_status(error)
    if (code is not None or not isinstance(error, APIError) or not isinstance(error.response, httpx.Response)
            or type(error.code) is not int or not 200 < error.code < 400
            or error.response.status_code != error.code):
        return code
    # Only a plain diagnostic can be overruled by its physical status. Preserve
    # legacy handling of separately declared errors, RPC details and mixed envelopes.
    status = error.details
    if isinstance(status, dict) and status.keys() == {"error"}:
        status = status["error"]
    if (not isinstance(status, dict) or not isinstance(status.get("message"), str)
            or not status.keys() <= {"code", "message", "status"}):
        return None
    declared = status.get("code", error.code)
    if type(declared) is not int or declared != error.code:
        return None
    if "status" in status:
        phrase = httpx.codes.get_reason_phrase(declared)
        if not phrase or status["status"] not in (phrase, phrase.upper().replace(" ", "_")):
            return None
    return declared


def is_retryable_exception(e: Exception) -> bool:
    if isinstance(e, (AntiTruncationError, IncompleteResponseError)):
        return False
    code = _retry_status(e)
    if code is not None:
        return is_retryable_status(code)
    if isinstance(
        e,
        (
            TimeoutError,
            httpx.TimeoutException,
            httpx.NetworkError,
            httpx.RemoteProtocolError,
            CurlTimeout,
            CurlConnectionError,
        ),
    ):
        return True
    if isinstance(e, (ValueError, TypeError, AttributeError, httpx.LocalProtocolError)):
        return False
    # 数字标记用有界正则匹配：裸子串 "429" 会误中 "port 4292"/"elapsed
    # 42912ms"，把不可重试错误判成可重试 → 白白重试烧配额（2026-10 修复）。
    return is_retryable_message(str(e))


def is_auth_or_billing_error(error: object) -> bool:
    """判断异常是否为单个凭证的鉴权失效或所属项目欠费/无权限错误。

    用途（对齐上游“坏凭证自动隔离”体系）：
    - Express Key 遇 401 API_KEY_INVALID / 项目欠费 → 当轮隔离该 Key 并切换下一个；
    - Cookie 通道遇同类错误 → 终止该通道并触发跨通道兜底；
    - 命中时同时打印红色醒目告警，提醒管理员删除或更换凭证。
    注意与可重试错误的区别：可重试错误换凭证后值得再试；坏凭证问题换一个
    凭证才有意义，同一把凭证重试只会得到相同结果。
    """
    if error is None:
        return False
    if getattr(error, "is_auth_or_billing", None) is True:
        return True
    if isinstance(error, (ValueError, TypeError)):
        # 本地参数构造错误与凭证无关（对齐上游：ValueError 直接排除）。
        return False
    code = _retry_status(error)
    if code in (401, 403):
        return True
    if code is not None and (code < 400 or is_retryable_status(code)):
        # Neither a non-error HTTP status nor a transient failure implicates a key because the
        # explanatory message mentions authentication or billing.
        return False
    low = str(error).lower()
    return any(marker in low for marker in AUTH_OR_BILLING_MARKERS)


def _retry_date_delay(value: str) -> float:
    date = parsedate_to_datetime(value)
    if date.tzinfo is None:
        # RFC 9110 §5.6.7: asctime-date is UTC. Match its English ctime
        # spelling (space- or zero-padded day), not every permissive email date.
        canonical = date.ctime()
        field = value.strip(" ")
        if field == canonical or (date.day < 10 and field == canonical[:8] + "0" + canonical[9:]):
            date = date.replace(tzinfo=UTC)
    return date.timestamp() - time.time()


def retry_after_seconds(value: Optional[str]) -> Optional[float]:
    """A valid Retry-After is a minimum, including HTTP dates (past = zero)."""
    if not isinstance(value, str) or not value or not value.isascii() or not value.isprintable():
        return None
    try:
        delay = float(value)
    except (ValueError, OverflowError):
        try:
            return max(0.0, _retry_date_delay(value))
        except (TypeError, ValueError, OverflowError, OSError):
            return None
    # An outsize nonnegative integer is a real advisory, never an invitation
    # to retry after the default few seconds. Non-numeric literals are invalid.
    if delay == math.inf and value.strip().isdigit():
        return delay
    return delay if math.isfinite(delay) and delay >= 0 else None


def bounded_sse_advisory(value: object) -> Optional[str]:
    """Only complete, valid ASCII hints go on the SSE wire; never truncate a delay."""
    if isinstance(value, str) and len(value) <= 128 and retry_after_seconds(value) is not None:
        return value
    return None


def response_retry_after(response) -> Optional[str]:
    """Return only an advisory safe to propagate to another protocol or caller."""
    value = getattr(response, "headers", {}).get("retry-after")
    return value if retry_after_seconds(value) is not None else None


def response_requests_delay(response) -> bool:
    """An immediate fallback is a retry too, even if its channel or wire shape changes."""
    return bool(retry_after_seconds(getattr(response, "headers", {}).get("retry-after")))


def exception_retry_after(error: Exception) -> Optional[str]:
    headers = getattr(getattr(error, "response", None), "headers", None)
    return headers.get("retry-after") if headers is not None else None


def advisory_headers(error: Exception) -> dict[str, str]:
    value = exception_retry_after(error)
    return {"retry-after": value} if retry_after_seconds(value) is not None else {}


def note_retry_deadline(request, deadline: float) -> float:
    """Record the encompassing route budget for deferred SDK generators too."""
    scope = getattr(request, "scope", None)
    if isinstance(scope, dict):
        state = scope.setdefault("state", {})
        deadline = min(state.get("upstream_retry_deadline", deadline), deadline)
        state["upstream_retry_deadline"] = deadline
    return deadline


def advisory_fits(value: Optional[str], request, *, deadline: Optional[float] = None) -> bool:
    seconds = retry_after_seconds(value)
    if seconds is None:
        return True
    if deadline is None:
        deadline = getattr(request, "scope", {}).get("state", {}).get("upstream_retry_deadline")
    return seconds <= 120 and (deadline is None or seconds < deadline - time.monotonic())


def _retry_delay_value(retry_after: Optional[str], default: float, attempt: int = 0, jitter: float = 1.0, *, identity_rotates: bool = True) -> float:
    """计算一次重试的等待秒数。

    - retry_backoff_mode == "fixed"（默认）：**固定间隔 + 小幅抖动**，不随重试次数
      增长——对「每次重试换 Key/换 Cookie」的语义最合适（旧实现按 2^attempt 放大
      并封顶 120 秒，只会越拖越久，2026-10 改为固定）。
    - retry_backoff_mode == "exponential"：按 2^attempt 放大并封顶 120 秒——
      单凭证场景配额按分钟窗口限流时，长蹲守成功率更高（对齐旧版行为，按需开启）。
    - default：基础间隔秒数（控制台 retry_backoff_seconds，默认 5）；
    - jitter：抖动幅度秒数（控制台 retry_jitter_seconds，默认 1），实际等待在
      [base - jitter/2, base + jitter/2] 内均匀采样，且不低于 0；
    - retry_after：上游 Retry-After（秒数或 HTTP 日期）。
    - identity_rotates（2026-11 P2-5）：本次重试是否**轮换身份**。
      True 是既有的已知换身份策略；Express 实际可能重用同一 Key，故显式传 False。
      仍钳位到 [0, base + jitter/2]——更短的服务器提示照常生效，更长的不再拖住重试。
      False（Cookie 通道，重试循环复用同一 Cookie）：上游的 Retry-After 对同一
      身份仍有约束力，上限放宽为 max(窗口上限, Retry-After)——旧实现无条件
      钳位，单 Cookie 部署遇限流时以 5.5s 间隔硬撞限流窗口，10 次重试预算
      白白烧完；保留 120 秒绝对上限防御天文数字。
    """
    base = max(0.0, default)
    try:
        mode = str(generation_setting(app_state, "retry_backoff_mode", "fixed") or "fixed").strip().lower()
    except Exception:
        mode = "fixed"
    if mode == "exponential":
        # 2^attempt 放大，封顶 120 秒（旧版行为）；attempt 钳位防溢出。
        base = min(120.0, base * (2 ** max(0, min(attempt, 30))))
    # 抖动只围绕非零基准生效：backoff=0 语义就是「立即重试」，
    # 不再叠加抖动（兼容零退避快速重试的既有用法）。
    half = max(0.0, jitter) / 2.0 if base > 0.0 else 0.0
    cap = base + half

    def fallback():
        if cap <= 0.0:
            return 0.0
        return random.uniform(max(0.0, base - half), cap)

    def hint_cap(hint: float) -> float:
        if identity_rotates:
            return cap
        return min(120.0, max(cap, hint))

    if not retry_after:
        return fallback()
    try:
        delay = float(retry_after)
    except (TypeError, ValueError):
        try:
            delay = _retry_date_delay(retry_after)
        except (TypeError, ValueError, OverflowError):
            return fallback()
        return max(0.0, min(delay, hint_cap(max(0.0, delay))))
    return min(delay, hint_cap(delay)) if math.isfinite(delay) and delay >= 0 else fallback()


def retry_delay(retry_after: Optional[str], default: float, attempt: int = 0, jitter: float = 1.0, *, error=None, identity_rotates: bool = True) -> float:
    delay = _retry_delay_value(retry_after, default, attempt, jitter, identity_rotates=identity_rotates)
    retry_wait(delay, error or "上游返回可重试错误或连接失败，详见关联日志。",
               expedite_allowed=retry_after is None)
    return delay


def exception_retry_delay(error: Exception, default: float, attempt: int = 0, jitter: float = 1.0, *, identity_rotates: bool = True) -> float:
    return retry_delay(exception_retry_after(error), default, attempt, jitter,
                       error=error, identity_rotates=identity_rotates)


async def wait_for_retry(request, delay: float) -> bool:
    """返回 False 表示断连；重试前和等待期间最多每半秒检查一次。"""
    deadline = time.monotonic() + delay
    while True:
        if request is not None:
            try:
                if await request.is_disconnected():
                    return False
            except Exception:
                pass
        remaining = deadline - time.monotonic()
        if remaining <= 0 or retry_expedited():
            return True
        await asyncio.sleep(min(remaining, 0.5))
