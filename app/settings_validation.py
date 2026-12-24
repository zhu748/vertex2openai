"""控制台设置的类型、枚举、数值范围与代理格式校验。"""

import math

from anti_truncation_rules import (
    STOP_USAGE_WAIT_MODES,
    validate_stop_exempt_tag,
    validate_stop_tag,
    validate_transport_tool_name,
)
import config
from config import EXPRESS_UA_PROFILES
from proxies.protocols import validate_proxy_uri
from proxy_config import ProxyFormatError, parse_proxy_list
import re

_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")
_MAX_MEOW_PERSONA_CHARS = 65536


def _validate_meow_persona(value: str) -> str | None:
    if len(value) > _MAX_MEOW_PERSONA_CHARS:
        return f"meow_wrap_custom_persona 长度不能超过 {_MAX_MEOW_PERSONA_CHARS} 字符（收到 {len(value)} 字符）。"
    if _SURROGATE_RE.search(value):
        return "meow_wrap_custom_persona 包含无效的 Unicode 代理字符。"
    if any((ord(c) < 32 and c not in ("\n", "\r", "\t")) or ord(c) == 127 for c in value):
        return "meow_wrap_custom_persona 包含不允许的控制字符。"
    return None


def keepalive_private_targets_allowed(override=None) -> bool:
    # Scalar validation must not initialize runtime state or live services.
    from keepalive import keepalive_private_targets_allowed as allowed
    return allowed(override=override)


def validate_keepalive_url(url: str, allow_private: bool = False) -> bool:
    from keepalive import validate_keepalive_url as validate
    return validate(url, allow_private=allow_private)


_SETTING_ENUMS = {
    "anti_truncation_mode": ("off", "nonstream", "stream", "both"),
    "anti_truncation_stop_usage_wait": STOP_USAGE_WAIT_MODES,
    "prefill_mode": ("smart", "keep_turn", "minimal", "off"),
    "native_thinking_mode": ("request", "off", "console"),
    "sampling_policy": ("auto", "deprecated", "allowed"),
    "thinking_g3_level": ("", "minimal", "low", "medium", "high", "xhigh"),
    "image_size": ("", "512", "1K", "2K", "4K"),
    "cookie_impersonate": ("off", "chrome", "edge", "safari", "firefox", "safari_ios"),
    "retry_backoff_mode": ("fixed", "exponential"),
}
# 数值键的允许范围（与读取侧的钳位逻辑一致，如 get_retry_settings 0-50/0-120）
_SETTING_NUMERIC_RANGE = {
    "anti_truncation_stop_count": (1, 1000),
    "retry_max": (0, 50),
    "first_reply_timeout_seconds": (0.0, config.MAX_TIMEOUT_SECONDS),
    "resumable_disconnect_grace_seconds": (0.0, config.MAX_TIMEOUT_SECONDS),
    "retry_backoff_seconds": (0.0, 120.0),
    "retry_jitter_seconds": (0.0, 60.0),
    "fake_streaming_interval": (0.0, 30.0),
    "img_compress_max_dim": (64, 8192),
    "img_compress_max_mb": (0.05, 32.0),
    "img_compress_quality": (10, 100),
    "resumable_ttl_seconds": (60, 604800),
    "resumable_max_streams": (1, 10000),
    "resumable_max_buffer_mb": (1, 1024),
    "resumable_max_total_mb": (1, 8192),
    "request_timeout_seconds": (30, config.MAX_TIMEOUT_SECONDS),
    "upstream_max_concurrency": (1, 1000),
    # 生图并发闸门：4K 生图单次峰值 RSS 可达 150-200MB，512MB 容器
    # 并发叠加即 OOMKill；默认 1，内存充裕的部署可调大
    "image_max_concurrency": (1, 64),
    "keepalive_interval": (5, 86400),
    # Cookie 短期令牌轮换间隔：Google 实测节奏 600s，下限 300 防误配成高频打点
    "cookie_refresh_interval_seconds": (300, 86400),
}
# 已有专项校验的键（代理格式 / 指纹档案白名单），通用层跳过避免重复
_SETTING_SPECIAL_KEYS = {"proxy_url", "proxy_urls", "express_ua_profile", "express_ua_custom", "model_overrides"}


def _check_setting_value(key: str, v) -> str | None:
    """校验单个设置值；返回错误消息或 None（合法）。"""
    if isinstance(v, float) and not math.isfinite(v):
        return f"{key} 必须是有限数字。"
    if key == "express_location_fallbacks":
        limit = config.MAX_EXPRESS_BACKUP_LOCATIONS
        if (not isinstance(v, list) or len(v) > limit
                or not all(config.express_location_is_valid(value) for value in v) or len(set(v)) != len(v)):
            return f"备用区域必须是最多 {limit} 个互不重复的有效区域名，例如 us-central1。"
        return None
    enum = _SETTING_ENUMS.get(key)
    if enum is not None:
        if not (isinstance(v, str) and v in enum):
            return f"{key} 必须是 {'/'.join(enum) or '空串'} 之一，收到的是「{v!r}」"
        return None
    default = config.DEFAULT_SETTINGS.get(key)
    if isinstance(default, bool):
        if not isinstance(v, bool):
            return f"{key} 必须是布尔值（true/false），收到的是「{v!r}」"
        return None
    if isinstance(default, (int, float)):
        # bool 是 int 的子类，先排除（true 会被当成 1 混过数字检查）
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return f"{key} 必须是数字（内置默认 {default}），收到的是「{v!r}」"
        if isinstance(default, int) and (not isinstance(v, int) and not v.is_integer()):
            return f"{key} 必须是整数。"
        lo, hi = _SETTING_NUMERIC_RANGE.get(key, (None, None))
        if lo is not None and not (lo <= v <= hi):
            return f"{key} 超出允许范围 [{lo}, {hi}]，收到的是 {v!r}"
        return None
    if isinstance(default, str):
        if not isinstance(v, str):
            return f"{key} 必须是字符串，收到的是「{v!r}」"
        if key == "cookie_authuser" and (
            len(v) > 128 or not v.isascii() or any(ord(c) < 32 or ord(c) == 127 for c in v)
        ):
            return "cookie_authuser 必须是不含控制字符的 ASCII 请求头，最多 128 字符。"
        if key == "anti_truncation_transport_tool_name":
            return validate_transport_tool_name(v)
        if key == "anti_truncation_stop_tag":
            return validate_stop_tag(v)
        if key == "anti_truncation_stop_exempt_tag":
            return validate_stop_exempt_tag(v)
        if key == "meow_wrap_custom_persona":
            return _validate_meow_persona(v)
        return None
    if default is None:
        # default_temperature / default_top_p / default_max_tokens：None=不注入，或数字
        if v is None:
            return None
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return f"{key} 必须是数字或 null（null=不注入默认值），收到的是「{v!r}」"
        if key == "default_max_tokens" and (not isinstance(v, int) or v <= 0):
            return f"{key} 必须是正整数或 null。"
        if key == "default_temperature" and not 0 <= v <= 2.0:
            # Gemini 上限 2.0：超界值保存时静默通过，之后每个请求注入默认值
            # 都会 400（不可重试），报错点离保存点十万八千里（2026-10 修复）。
            return f"{key} 必须在 [0, 2] 范围内，或为 null。"
        if key == "default_top_p" and not 0 <= v <= 1:
            return f"{key} 必须在 [0, 1] 范围内，或为 null。"
        return None
    return None


def validate_settings_patch(patch: dict, keys_scope=None) -> dict | None:
    """批量校验设置键值形态。返回 {field, error} 或 None（全部合法）。

    keys_scope 限定允许校验的键集合（如 set(PER_MODEL_KEYS)），
    None = 全部 DEFAULT_SETTINGS 键。未知键由 update_settings /
    set_model_override 静默忽略（保持旧行为），这里不报错。
    """
    for k, v in patch.items():
        if keys_scope is not None and k not in keys_scope:
            continue
        if k not in config.DEFAULT_SETTINGS or k in _SETTING_SPECIAL_KEYS:
            continue
        err = _check_setting_value(k, v)
        if err:
            return {"field": k, "error": err}
    if "anti_truncation_stop_exempt_tag" in patch and (
        keys_scope is None or "anti_truncation_stop_exempt_tag" in keys_scope
    ):
        exempt = patch["anti_truncation_stop_exempt_tag"]
        stop_tag = patch.get("anti_truncation_stop_tag")
        if isinstance(exempt, str) and exempt and isinstance(stop_tag, str) and exempt == stop_tag:
            return {"field": "anti_truncation_stop_exempt_tag", "error": "豁免标签不能与截停标签相同。"}
    return None


def validate_global_settings_patch(patch: dict) -> dict | None:
    """全局设置额外校验通道参数；抗截断只能在模型专属设置启用。"""
    if "anti_truncation_mode" in patch and patch["anti_truncation_mode"] != "off":
        return {"error": "抗截断后缀只能按模型开启，请使用模型专属设置。", "field": "anti_truncation_mode"}
    for field in ("proxy_url", "proxy_urls"):
        if field not in patch:
            continue
        if field == "proxy_url" and not isinstance(patch[field], str):
            return {"error": "proxy_url 必须是字符串。", "field": field}
        if field == "proxy_urls" and not isinstance(patch[field], list):
            return {"error": "proxy_urls 必须是数组。", "field": field}
        try:
            proxies = parse_proxy_list(patch[field])
        except ProxyFormatError as exc:
            return {"error": str(exc), "field": field}
        if len(proxies) > 32:
            return {"error": "每个代理列表最多 32 条。", "field": field}
        for index, proxy in enumerate(proxies):
            err = validate_proxy_uri(proxy)
            if err:
                return {"error": f"第 {index + 1} 条代理地址格式不合法：{err}", "field": field}
    if "express_ua_profile" in patch:
        v = patch["express_ua_profile"]
        if not isinstance(v, str) or v not in EXPRESS_UA_PROFILES:
            return {
                "error": f"express_ua_profile 必须是 {'/'.join(EXPRESS_UA_PROFILES)} 之一，收到的是「{v}」",
                "field": "express_ua_profile",
            }
    if "express_ua_custom" in patch and (not isinstance(patch["express_ua_custom"], str)):
        return {"error": "express_ua_custom 必须是字符串。", "field": "express_ua_custom"}
    if "express_ua_custom" in patch:
        custom_ua = patch["express_ua_custom"]
        if not custom_ua.isascii() or any(ord(c) < 32 or ord(c) == 127 for c in custom_ua):
            return {
                "error": "express_ua_custom 必须为不含控制字符的 ASCII 请求头。",
                "field": "express_ua_custom",
            }
    if "keepalive_url" in patch:
        v = patch["keepalive_url"]
        if not isinstance(v, str):
            return {"error": "keepalive_url 必须是字符串。", "field": "keepalive_url"}
        v = v.strip()
        # SEC-P2-6：私网/环回目标需 keepalive_allow_private 显式放行——同一
        # 补丁里同时改两个键时以补丁新值为准（先开开关再填私网 URL）。
        allow_private = keepalive_private_targets_allowed(
            override=patch.get("keepalive_allow_private"))
        if not validate_keepalive_url(v, allow_private=allow_private):
            if v and validate_keepalive_url(v, allow_private=True):
                return {"error": "keepalive_url 指向私网/环回地址：请在同一保存里先开启 keepalive_allow_private（默认拒绝，防内网探测）。",
                        "field": "keepalive_url"}
            return {"error": "keepalive_url 必须是包含主机名的合法 HTTP(S) 地址（例如 https://你的域名/healthz），或留空关闭保活。",
                    "field": "keepalive_url"}
    return validate_settings_patch(patch)
