"""
模型能力矩阵（按家族识别）

用于决定：
- 每个模型支持的思考方式（thinking_level / 无）与合法档位
- 可用的采样参数集合（避免把不支持的参数发给模型导致 400）
- 生图模型支持的宽高比与分辨率白名单
- 是否要求最后一条消息为 user（Gemini 3.x 强制，否则 400 → 影响预填充）

设计原则：**按家族模式识别，而非写死每个型号**，因此往 vertexModels.json 里新增模型 ID
基本即插即用；未知/未来型号保守回退到“最新代（gemini-3）”档案。

依据（2026-07 官方文档核实）：
- thinking: ai.google.dev/gemini-api/docs/thinking
- 3.6/3.5 开发指南（采样弃用 + 预填充 400 + 去 candidate_count）
- 生图: ai.google.dev/gemini-api/docs/image-generation ；Agent Platform 3-pro-image / 3-1-flash-image
- per-model 官方档位表与档位收敛：vertex-master internal/transform/thinking.go
  （thinkingKindForModel / supportedThinkingLevel / thinkingLevelForBudget，核对于 2026-10-22）
- 全量档位重核（aistudio.google.com/docs/thinking + /docs/latest-model，2026-11-19）：
  XHIGH 仅 Gemini 4 Neon / 4 Hydrogen 支持（两者默认 high，四档 low/medium/high/xhigh）；
  minimal 官方明确「Gemini 4 与 3.8-flash 不支持」；4 Argon / Carbon / 3.8-flash 默认 medium。
- Gemini Helium（2026-12-18 官方模型页 + 开发者指南）：五档 minimal/low/medium/high(默认)/xhigh，
  名字不带版本号（按未知型号前向安全处理：采样参数默认已废弃）；单次默认输出上限 65536，
  超过 65536 需显式开启长解码（最高 1048576）。
"""

import re
from typing import Any, Dict, Optional

from capability_overrides import get_capability_override
from model_resource import model_id_for_policy
from models import normalize_content_part

# 所有“采样类”参数键（用于按模型剥离）
SAMPLING_KEYS = {
    "temperature", "top_p", "top_k",
    "presence_penalty", "frequency_penalty",
    "candidate_count", "seed", "stop_sequences", "max_output_tokens",
}

# 惩罚参数：新版 Gemini 收到非零 presence_penalty / frequency_penalty 直接 400。
# 默认从所有模型档案的 allowed_sampling 剔除（由 sanitize_sampling 自动剥离）；
# 前端仍可传这两个字段，但反代不会把它们发给 Google。
PENALTY_KEYS = {
    "presence_penalty", "frequency_penalty",
}

# ---- 生图分辨率与比例白名单 ----
# 出处：Agent Platform gemini-3-pro-image / gemini-3-1-flash-image / gemini-nano-banana-2-1
#      模型文档（核对于 2026-10-13）：三者均为 15 种宽高比
#      「1:1, 3:2, 2:3, 3:4, 1:4, 4:1, 4:3, 4:5, 5:4, 1:8, 8:1, 9:16, 16:9, 21:9, 9:21」
_PRO_IMAGE_ARS = {"1:1", "3:2", "2:3", "3:4", "1:4", "4:1", "4:3", "4:5", "5:4",
                 "1:8", "8:1", "9:16", "16:9", "21:9", "9:21"}
_FLASH_IMAGE_ARS = _PRO_IMAGE_ARS
_NANO_BANANA_ARS = _PRO_IMAGE_ARS

# OpenAI images 风格 size（dall-e-2/3、gpt-image-1）→ Gemini 宽高比。
# 旧实现只映射 1024x1024/1024x768/768x1024 三个值：dall-e-3 与
# gpt-image-1 的竖版/横版（1536x1024 等 4 个）会落到“无比例”分支，
# 客户端明确选择的构图被静默丢弃（2026-11 补全）。
_SIZE_AR_MAP = {
    "1024x1024": "1:1",
    "1024x768": "4:3",
    "768x1024": "3:4",
    "1536x1024": "3:2",
    "1024x1536": "2:3",
    "1792x1024": "16:9",
    "1024x1792": "9:16",
}

# ---- 思考档位阶梯（由低到高）----
# 出处：Agent Platform → Get started with Gemini 3（核对于 2026-07-26）
#   MINIMAL 仅 Gemini 3 Flash / 3.1 Flash-Lite 有；
#   MEDIUM 覆盖 Gemini 3 Flash / 3.1 Pro / 3.1 Flash-Lite；
#   LOW / HIGH 所有 3.x 都有。
# 补充核对（vertex-master thinking.go，2026-10-22）：
#   gemini-3-pro(-preview) 官方仅 LOW/HIGH 两档，MEDIUM 会 400 → 折叠到 HIGH；
#   3.7/3.8 Flash 与 Gemini 4（Argon / Carbon）仅 LOW/MEDIUM/HIGH；
#   3.1-flash-image(-lite) 仅 MINIMAL/HIGH。
# 全量重核（aistudio thinking 文档，2026-11-19）：
#   XHIGH 仅 Gemini 4 Neon / 4 Hydrogen 有（两者默认 HIGH）；
#   minimal 官方明确 Gemini 4 全系与 3.8-flash 不支持。
_LEVEL_ORDER = ["minimal", "low", "medium", "high", "xhigh"]

# MINIMAL 的可用性上界（含）：3.6 及更早的非 Pro 机型实测/文档支持 MINIMAL
# （3.6-flash 已真机验证 MINIMAL 生效、思考归零）。
# 出处：intro_gemini_3_7_flash.ipynb（核对于 2026-08-14）——3.7 Flash 的档位表
#   只列出 LOW / MEDIUM / HIGH，未提及 MINIMAL，且默认档位为 medium
#   （"replaced the high setting used in older Gemini 3 models"）。
# 方向性：漏给 MINIMAL 只是少压一点思考（拿到 LOW，不报错）；多给不支持的枚举会 400。
#   因此 3.7 及更新型号一律不提供 MINIMAL，等真机验证后再逐个放开。
_MINIMAL_MAX_VERSION = (3, 6)


def _supports_minimal(major: int, minor: int, is_pro: bool) -> bool:
    """该型号是否提供 MINIMAL 思考档位。"""
    if is_pro:
        return False                                  # Pro 系最低 LOW（官方）
    return (major, minor) <= _MINIMAL_MAX_VERSION


# 官方支持 XHIGH 的型号名单（aistudio thinking 文档，核对于 2026-11-19；
# Gemini Helium 开发者指南，核对于 2026-12-19）：
# - Gemini 4 Neon / 4 Hydrogen——四档 low/medium/high(默认)/xhigh；
# - Gemini Helium——五档 minimal/low/medium/high(默认)/xhigh（minimal 仅 API，Antigravity 不提供）。
# XHIGH 不能按版本号推导（同为 4 系的 Argon / Carbon 就没有），只能按名单维护；
# 新型号发布后查官方档位表再增补。
_XHIGH_MODELS = ("gemini-4-neon", "gemini-4-hydrogen", "gemini-helium")


def _supports_xhigh(name: str) -> bool:
    """该型号是否提供 XHIGH 思考档位（按官方型号名单，非版本推导）。"""
    return any(marker in name for marker in _XHIGH_MODELS)


def _clamp_level(level: str, levels: set) -> str:
    """把任意档位夹到该模型的合法档位集合内。

    规则：**优先向下就近取**，向下没有再向上。
    这条方向性很关键——用户把档位调低是为了减少思考，
    旧实现对非法档位一律兜底成 "high"，导致 Pro 模型上选 minimal 反而拿到 high，
    与用户意图完全相反（P0-1）。
    """
    if not levels:
        return "low"
    if level in levels:
        return level
    try:
        idx = _LEVEL_ORDER.index(level)
    except ValueError:
        idx = _LEVEL_ORDER.index("high")   # 未知词按最高处理，再向下夹
    for i in range(idx, -1, -1):           # 先向下找最接近的合法档
        if _LEVEL_ORDER[i] in levels:
            return _LEVEL_ORDER[i]
    for i in range(idx + 1, len(_LEVEL_ORDER)):   # 向下没有再向上
        if _LEVEL_ORDER[i] in levels:
            return _LEVEL_ORDER[i]
    return sorted(levels)[0]


def collapse_level(level: str, levels: set) -> str:
    """把请求档位折叠到该模型的合法档位集合。

    对齐 vertex-master internal/transform/thinking.go supportedThinkingLevel
    的收敛语义：档位在集合内 → 原样；两档模型缺 MEDIUM 时 MEDIUM → HIGH
    （向上折叠——用户选 medium 的意图是"要可观思考"，压到低档违背意图，
    且直接下发 MEDIUM 会 400）；其余一律向下就近（NONE/MINIMAL/LOW 压到
    模型最低合法档，保住 P0-1 "调低=少思考"的方向性）。

    等价于 vertex-master 四类模型的收敛表：
    - LevelsLowHigh（3-pro-preview）：NONE/MINIMAL/LOW→LOW，MEDIUM/HIGH→HIGH
    - LevelsNoMinimal（3.1-pro / 3.7/3.8-flash / 4-argon / 4-carbon）：NONE/MINIMAL→LOW
    - LevelsMinimalHigh（3.1-flash-image）：NONE/MINIMAL/LOW→MINIMAL，MEDIUM→HIGH
    - LevelsAll（3.6- Flash）：NONE→MINIMAL

    XHIGH（4 Neon / Hydrogen 专有）：其余模型就近向下压到 HIGH
    （XHIGH→HIGH），保住“选最高档=拿到该模型最高合法档”的方向性。
    """
    if not levels:
        return "low"
    if level in levels:
        return level
    if level == "medium" and "high" in levels:
        return "high"     # 缺 MEDIUM 的两档模型：向上折叠（对齐 vertex-master）
    return _clamp_level(level, levels)


def sort_levels(levels) -> list:
    """按强度而非字典序排列档位，供控制台下拉框使用。"""
    known = [lv for lv in _LEVEL_ORDER if lv in levels]
    extra = sorted(lv for lv in levels if lv not in _LEVEL_ORDER)
    return known + extra


# ---------------------------------------------------------------------------
# 模型别名后缀域（2026-11 P3-2 自 anti_truncation 归位）：后缀表与别名拆分是
# 纯字符串解析，supports_transport 需要 get_profile——三者本质都是模型能力
# 档案的查询面，住在档案层后 anti_truncation 不再被本模块反向引用。
# anti_truncation re-export 这三个名字以保持历史 import 路径与测试 seam。
# ---------------------------------------------------------------------------
SUFFIX_MODES = {
    "-antitruncation-nonstream": "nonstream",
    "-antitruncation-stream": "stream",
    "-antitruncation": "stream",  # short alias accepted for manual clients
}


def split_model_alias(model: str) -> tuple[str, str | None]:
    """Strip only our suffix; keep the upstream model's original spelling."""
    name = model.strip()
    folded = None
    try:
        for suffix, mode in SUFFIX_MODES.items():
            if folded is None and type(name) is str:
                folded = name.lower()
            if (folded if folded is not None else name.lower()).endswith(suffix):
                # Release the folded copy before slicing, without closing the rule iterator.
                folded = None
                return name[:-len(suffix)], mode
        return name, None
    finally:
        # Avoid keeping the folded copy alive through an exception traceback.
        del folded


def supports_transport(model: str) -> bool:
    """该模型是否走文本传输（抗截断参数流只对纯文本生成模型有意义）。"""
    name, _ = split_model_alias(model_id_for_policy(model))
    return (not get_profile(name)["is_image"]
            and not re.search(r"audio|tts|live|embed|video|robotics", name, re.I))


_THINK_SUFFIX = re.compile(r"-think-(minimal|low|medium|high|xhigh|off|none)$", re.I)


def strip_known_suffixes(name: str) -> str:
    """去掉抗截断 / -search / 分辨率 / 思考档位别名，得到判断家族用的基础名。"""
    n, _ = split_model_alias(name.lower())
    return re.sub(r"(?:-search|-1k|-2k|-4k|-512|-think-(?:minimal|low|medium|high|xhigh|off|none))+$", "", n)


def _temp_deprecated(name: str) -> bool:
    """temperature/top_p/top_k 是否已废弃。

    据官方 latest-model 文档：自 Gemini 3.6 Flash 与 Gemini 3.5 Flash-Lite 起，
    以及**所有更新/未来的 Gemini 模型**，这三个采样参数被废弃（现忽略、未来 400），
    需从请求中移除。更早的 3.x（3.0–3.5 非 lite）仍接受（但建议保持默认）。
    """
    n = name.lower()
    m = re.search(r"gemini-(\d+)(?:\.(\d+))?", n)
    if not m:
        return True  # 未知/未来型号 → 前向安全，按已废弃处理
    major = int(m.group(1))
    minor = int(m.group(2) or 0)
    if major >= 4:
        return True
    if major == 3 and minor >= 6:
        return True
    if major == 3 and minor == 5 and "flash-lite" in n:
        return True
    return False


def get_profile(model_name: str) -> Dict[str, Any]:
    """返回给定模型的能力档案（带缓存）。

    单次请求链路会重复调用 5+ 次（后缀剥离、采样裁剪、思考档位、生图校验…），
    每次都重新做后缀剥离 + 两轮正则 + 集合运算；这里按归一化后的名字缓存
    计算结果。安全性：apply_sampling_policy 已经返回浅拷贝不修改入参，
    其余调用方均只读——缓存直接共享同一 dict 是安全的。
    缓存条目数封顶（模型名来自客户端请求，不设限会被任意名字撑爆内存）；
    满了整体清空重算，成本仅是单次档案计算。dict 读写依赖 GIL 原子性，
    最坏竞态也只是重复计算一次，无需加锁。
    """
    raw = model_id_for_policy(model_name).lower()
    cached = _profile_cache.get(raw)
    if cached is not None:
        return cached
    profile = _apply_config_capability_override(_compute_profile(raw), strip_known_suffixes(raw))
    if len(_profile_cache) >= _PROFILE_CACHE_LIMIT:
        _profile_cache.clear()
    _profile_cache[raw] = profile
    return profile


_PROFILE_CACHE_LIMIT = 512
_profile_cache: Dict[str, Dict[str, Any]] = {}


def clear_profile_cache() -> None:
    _profile_cache.clear()


def _apply_config_capability_override(profile: Dict[str, Any], name: str) -> Dict[str, Any]:
    override = get_capability_override(name)
    if not override:
        return profile

    updated = dict(profile)
    for key in ("family", "is_image", "max_nonstream_output_tokens", "supports_search",
                "supports_stream_fc_args", "requires_user_last_turn"):
        if key in override:
            updated[key] = override[key]
    if levels := override.get("thinking_levels"):
        updated["thinking_levels"] = set(levels)
    if "image_sizes" in override:
        updated["image_sizes"] = set(override["image_sizes"])
    if "image_aspect_ratios" in override:
        updated["image_aspect_ratios"] = set(override["image_aspect_ratios"])
    if updated["is_image"] and not profile["is_image"]:
        # Catalog-only image models must not inherit sampling fields from the
        # text-name heuristic. Image requests ignore the text policy on both routes.
        updated["allowed_sampling"] = set()
        updated.pop("sampling_advice", None)
    if "sampling_deprecated" in override and not updated.get("is_image"):
        allowed = set(updated.get("allowed_sampling", set()))
        if override["sampling_deprecated"]:
            allowed -= {"temperature", "top_p", "top_k"}
            updated["sampling_advice"] = "deprecated"
        else:
            allowed |= {"temperature", "top_p", "top_k"}
            allowed.discard("candidate_count")
            updated["sampling_advice"] = "recommend_default"
        updated["allowed_sampling"] = allowed
    return updated


def _image_profile(name: str) -> Dict[str, Any]:
    """生图模型档案（name 已剥后缀并 lower）。"""
    is_nano = "nano-banana" in name
    is_lite = "flash-lite" in name
    is_flash = "flash" in name
    # 官方合法 thinking 档位（Agent Platform，核对于 2026-10-13）：
    #   nano-banana-2.1: MINIMAL / MEDIUM / HIGH
    #   3.1-flash-image: MINIMAL / HIGH
    #   3-pro-image:     仅 HIGH
    # 默认档位统一 HIGH（用户决策 2026-10-13）。
    if is_nano:
        ars, sizes = _NANO_BANANA_ARS, {"1K", "2K", "4K"}
        thinking_levels = {"minimal", "medium", "high"}
    elif is_lite:
        ars, sizes = _PRO_IMAGE_ARS, {"1K"}
        thinking_levels = {"minimal", "high"}
    elif is_flash:
        ars, sizes = _FLASH_IMAGE_ARS, {"512", "1K", "2K", "4K"}
        thinking_levels = {"minimal", "high"}
    else:  # pro-image 及未知生图
        ars, sizes = _PRO_IMAGE_ARS, {"1K", "2K", "4K"}
        thinking_levels = {"high"}
    return {
        "family": "image",
        "is_image": True,
        "thinking_kind": "level",
        "thinking_levels": thinking_levels,
        "default_level": "high",
        "allowed_sampling": set(),          # 生图剥离所有采样参数
        "supports_stream_fc_args": False,
        "max_nonstream_output_tokens": None,
        "image_aspect_ratios": ars,
        "image_sizes": sizes,
        "supports_search": True,
        "requires_user_last_turn": True,
    }


def _g3_profile(name: str, match, major: int, minor: int) -> Dict[str, Any]:
    """Gemini 3.x / 4.x 文本档案（match 为版本正则结果，可 None）。"""
    is_pro = "pro" in name
    # Gemini 3.x：思考用 thinking_level（取代 thinking_budget），且不支持 candidate_count。
    # temperature/top_p/top_k：自 3.6 Flash / 3.5 Flash-Lite 起（及所有更新/未来模型）已废弃，
    # 官方要求从请求移除（现忽略、未来 400）；更早的 3.x 仍可用但建议保持默认。
    levels = {"low", "medium", "high"}
    if is_pro and major == 3 and minor == 0:
        # Gemini 3 Pro（含 -preview）：官方档位仅 LOW/HIGH 两档
        # （vertex-master thinkingModelLevelsLowHigh）——下发 MEDIUM 会 400，
        # 在 resolve_thinking 里向上折叠到 HIGH。
        levels = {"low", "high"}
    elif _supports_minimal(major, minor, is_pro):
        levels = levels | {"minimal"}
    if _supports_xhigh(name):
        # Gemini 4 Neon / Hydrogen：官方四档（low/medium/high/xhigh）
        # （aistudio thinking 文档，核对于 2026-11-19）
        levels = levels | {"xhigh"}
    if "flash-lite" in name and "minimal" in levels:
        default_level = "minimal"
    elif is_pro or _supports_xhigh(name):
        # Pro 与 4 Neon / Hydrogen 官方默认 high
        # （Neon/Hydrogen 档位表 "low, medium, high (default), xhigh"）
        default_level = "high"
    else:
        # 非 Pro 的 3.x 与 4 Argon / Carbon 默认 medium。3.7 Flash 官方
        # 明确默认 medium（取代旧 3.x 的 high），与这里一致。
        default_level = "medium"
    allowed = set(SAMPLING_KEYS)
    allowed.discard("candidate_count")  # 所有 Gemini 3.x 不支持 candidate_count
    allowed -= PENALTY_KEYS  # 惩罚参数默认剥离：新版 Gemini 收到非零值直接 400
    temp_dep = _temp_deprecated(name)
    if temp_dep:
        allowed -= {"temperature", "top_p", "top_k"}
    max_nonstream_tokens = None
    # Helium 名字不带版本号（major 回落到 3），但其 xhigh 档位与 Neon/Hydrogen 同级，
    # 单次默认输出上限同为 65536（官方开发者指南：超过 65536 需显式开启长解码）。
    if major >= 4 or _supports_xhigh(name):
        max_nonstream_tokens = 65536 if _supports_xhigh(name) else 32768
    return {
        "family": "g3",
        "is_image": False,
        "thinking_kind": "level",
        "thinking_levels": levels,
        "default_level": default_level,
        "allowed_sampling": allowed,
        "supports_stream_fc_args": (
            match is not None and major >= 3 and not (major == 3 and minor == 1 and "flash-lite" in name)
        ),
        "max_nonstream_output_tokens": max_nonstream_tokens,
        "sampling_advice": "deprecated" if temp_dep else "recommend_default",
        "supports_search": True,
        "requires_user_last_turn": True,
    }


def _compute_profile(name: str) -> Dict[str, Any]:
    """能力档案的实际计算（入参已 lower，由 get_profile 缓存后调用）。"""
    name = strip_known_suffixes(name)
    # ---- 生图模型 ----
    # 识别规则："image" in name 覆盖 3.x 生图；"nano-banana" in name 覆盖 Nano Banana 家族
    # （gemini-nano-banana-2.1 名字里不带 image，不加这条会被误判为文本模型）。
    if "image" in name or "nano-banana" in name:
        return _image_profile(name)
    # ---- 文本 / 多模态 ----
    match = re.search(r"gemini-(\d+)(?:\.(\d+))?", name)
    major = int(match.group(1)) if match else 3          # 未知 → 视作最新代
    minor = int(match.group(2)) if (match and match.group(2)) else 0
    if major >= 3:
        return _g3_profile(name, match, major, minor)
    # ---- 更早（2.0 / 1.5 等）：无思考、全采样、宽松 ----
    return {
        "family": "legacy",
        "is_image": False,
        "thinking_kind": None,
        "allowed_sampling": set(SAMPLING_KEYS) - PENALTY_KEYS,
        "supports_stream_fc_args": False,
        "supports_search": True,
        "requires_user_last_turn": False,
    }


# 客户端 reasoning_effort 归一化（SillyTavern 等会发 min/minimal/max/xhigh/auto 等）。
# xhigh / x-high / very_high / max 保留为 xhigh：这是 4 Neon / Hydrogen 的真实档位
# （官方四档 low/medium/high/xhigh）；不支持的模型由 _collapse_level 就近压到 high
# （方向性与 P0-1 一致：选最高档拿到该模型最高合法档）。旧实现把 xhigh 一律折成
# high，Neon/Hydrogen 上永远选不到官方最高档 xhigh（2026-11-19 修正）。
_EFFORT_ALIASES = {
    "min": "minimal", "minimal": "minimal",
    "low": "low", "medium": "medium", "med": "medium",
    "high": "high", "xhigh": "xhigh", "x-high": "xhigh", "very_high": "xhigh", "max": "xhigh",
    "none": "off", "off": "off", "disabled": "off",
}


def norm_effort(e: Optional[str]) -> Optional[str]:
    if not isinstance(e, str):
        return None
    s = e.strip().lower()
    if not s or s == "auto":
        return None  # auto/空 → 交给控制台/模型默认
    return _EFFORT_ALIASES.get(s, s)


def _effort(request: Any) -> Optional[str]:
    e = getattr(request, "reasoning_effort", None)
    if not e and getattr(request, "model_extra", None):
        e = request.model_extra.get("reasoning_effort")
    return norm_effort(e)


def _extra(request: Any, key: str) -> Any:
    v = getattr(request, key, None)
    if v is None and getattr(request, "model_extra", None):
        v = request.model_extra.get(key)
    return v


def resolve_thinking(model_name: str, request: Any, settings: Dict[str, Any],
                     prefill_active: bool = False) -> Dict[str, Any]:
    """
    计算思考配置（中立结构，各通道再转成自己的线格式）。
    返回 {"mode": None} 或 {"mode":"level","level":..}

    优先级（默认）：单次请求 reasoning_effort > 控制台/该模型专属 > 家族默认。

    控制台 native_thinking_mode（原生思考控制，向后兼容旧 hide_thoughts/thinking_force_console 布尔）：
    - "request"（默认）：跟随请求 effort（无则控制台/模型默认）。
    - "off"（关闭原生思考，酒馆预设推荐）：把思考压到该模型最低合法档
      （3.x/4.x=minimal/low，生图=minimal/high），忽略前端 effort，并 include_thoughts=False。**重要：batchGraphql(Studio) 会忽略
      includeThoughts，故 Cookie 通道还需在响应侧剥离思考块（见 chat_completions）；把档位压到 minimal
      才是 Studio 下真正减少原生思考、避免重预设思考阶段被截断的关键（已真机验证）。**
    - "console"（强制控制台档位）：忽略前端 effort，用控制台/该模型专属档位（未设则模型默认）。

    Claude thinking.type=disabled 独立控制是否回传思考，不改变上述档位优先级。
    另外 prefill_suppress_thinking（默认开）：检测到预填充时等效走 "off" 压制路径。
    """
    prof = get_profile(model_name)
    if prof["thinking_kind"] is None:
        return {"mode": None}

    settings = settings or {}

    # 统一的“原生思考控制”模式：request（跟随请求）| off（关闭原生思考）| console（强制控制台档位）
    # 向后兼容旧布尔开关（上一版的 hide_thoughts / thinking_force_console）。
    mode = settings.get("native_thinking_mode")
    if mode not in ("request", "off", "console"):
        if settings.get("hide_thoughts"):
            mode = "off"
        elif settings.get("thinking_force_console"):
            mode = "console"
        else:
            mode = "request"

    # suppress = 关闭原生思考（压到最低 + 隐藏 + 忽略前端）。预填充压制也走这条路。
    # 小猫套壳（_meow_wrapped）：预设把思考挪进 think_nya（顶层 EFFORT LEVEL: 0、
    # 删掉 reasoning_effort），原生思考也压到最低并隐藏，避免和 think_nya 双重思考；
    # console 是用户显式强制的档位，仍按 console 走。
    meow_suppress = bool(getattr(request, "_meow_wrapped", False)) and mode != "console"
    suppress = bool(
        mode == "off"
        or (prefill_active and settings.get("prefill_suppress_thinking", True))
        or meow_suppress
    )
    ignore_client = bool(suppress or mode == "console")

    requested_model, _ = split_model_alias(getattr(request, "model", "") or model_name)
    inline = _THINK_SUFFIX.search(re.sub(r"(?:-search|-1k|-2k|-4k|-512)+$", "", requested_model,
                                         flags=re.I))
    inline_effort = norm_effort(inline[1]) if inline else None
    req_effort = None if ignore_client else (_effort(request) or inline_effort)
    suppress = suppress or (not ignore_client and inline_effort == "off" and req_effort == "off")
    include_thoughts = not suppress and not getattr(request, "_claude_disable_thinking", False)

    if prof["thinking_kind"] == "level":
        levels = prof["thinking_levels"]
        if suppress:
            # 压制：3.x 无法完全关闭思考 → 压到该模型最低合法档并隐藏
            # （NoMinimal 模型上 minimal 收敛为 low，对齐 vertex-master NONE→LOW）
            return {"mode": "level", "level": collapse_level("minimal", levels),
                    "include_thoughts": False}
        level = req_effort or settings.get("thinking_g3_level") or prof.get("default_level", "high")
        level = str(level).lower()
        if level in ("off", "none"):
            level = "minimal"
        # 折叠到该模型合法档位（缺 MEDIUM 的两档模型上 MEDIUM→HIGH，
        # 其余向下就近；对齐 vertex-master supportedThinkingLevel）
        level = collapse_level(level, levels)
        return {"mode": "level", "level": level, "include_thoughts": include_thoughts}

    return {"mode": None}


def apply_sampling_policy(profile: Dict[str, Any], settings: Dict[str, Any]) -> Dict[str, Any]:
    """用控制台的「采样参数处理」覆盖自动判定，返回修正后的档案副本。

    自动判定按版本号（3.6+ / 3.5-flash-lite / 4.x 起废弃），但版本号表达不了
    "号更小却发布更晚"的情况——比如日后出一个 gemini-3.5-pro，官方按"更新模型"
    废弃采样，版本判据却会放行。有了这个开关，加模型就不必改代码。

      auto       —— 用内置版本判定（默认）
      deprecated —— 强制剥离 temperature / top_p / top_k
      allowed    —— 强制保留（官方澄清某模型仍可调时用）
    """
    policy = str(settings.get("sampling_policy", "auto") or "auto").lower()
    if policy not in ("deprecated", "allowed") or profile.get("is_image"):
        # 生图本来就剥离全部采样，不受该开关影响。返回副本而非缓存本体：
        # get_profile 的文档承诺“返回已浅拷贝不修改入参”，直接共享缓存
        # dict 的话首个未来调用方一旦原地修改就污染所有后续请求（2026-10 修复）。
        return dict(profile)
    prof = dict(profile)
    allowed = set(prof.get("allowed_sampling", set()))
    if policy == "deprecated":
        allowed -= {"temperature", "top_p", "top_k"}
        prof["sampling_advice"] = "deprecated"
    else:
        allowed |= {"temperature", "top_p", "top_k"}
        # candidate_count 是 3.x 的硬限制，不归这个开关管
        if prof.get("family") == "g3":
            allowed.discard("candidate_count")
        prof["sampling_advice"] = "recommend_default"
    prof["allowed_sampling"] = allowed
    return prof


def sanitize_sampling(config: Dict[str, Any], profile: Dict[str, Any]) -> Dict[str, Any]:
    """按档案剥离不支持的采样参数（防止未来 3.x 传弃用参数直接 400）。"""
    allowed = profile.get("allowed_sampling", set())
    for key in list(config.keys()):
        if key in SAMPLING_KEYS and key not in allowed:
            config.pop(key, None)
    return config


def image_resolution_suffix(name: str) -> tuple[str, Optional[str]]:
    """拆掉生图模型名尾部的分辨率后缀（-1k/-2k/-4k/-512），返回 (基础名, 档位)。

    旧实现只在 _strip_known_suffixes（家族识别）里剥这些后缀：客户端发
    gemini-3.1-flash-image-4k 时档案判定正确，但完整模型名原样发给上游
    （目录里不存在该 ID → 404），后缀也从未转成 imageConfig.imageSize
    ——别名“认得出、不生效”（2026-11 修复）。

    仅当去掉后缀后的基础名仍是生图档案时才剥离，避免误伤未来真以
    -4k 结尾命名的文本模型；与 _strip_known_suffixes 的家族识别口径
    一致。

    组合次序（2026-11 第五轮）：允许档位后缀后再跟 -search
    （"model-4k-search"）——两通道名归一只剩“先 -search 后档位”，这种
    次序下档位提示对 resolve_image_size 不可见（静默回落 1K）。目录
    虽从不叠加两种变体，手打名两种次序都应解析出档位；返回的基础名
    保留原始大小写（发往上游）。
    """
    if not name:
        return name, None
    lowered = name.lower()
    # 尾部 -search 先剥再找档位（保持返回基础名不含该后缀）；返回基础名
    # 仍带 -search 时由 strip_image_and_search_suffixes 继续循环处理。
    search_len = 0
    if lowered.endswith("-search") and len(lowered) > len("-search"):
        search_len = len("-search")
    probe = lowered[: len(lowered) - search_len] if search_len else lowered
    for suffix in ("-4k", "-2k", "-1k", "-512"):
        if probe.endswith(suffix) and len(probe) > len(suffix):
            base = name[: len(name) - search_len - len(suffix)]
            if get_profile(base)["is_image"]:
                return base, suffix[1:].upper()   # "-4k"→"4K"、"-512"→"512"
    return name, None


def strip_image_resolution_suffix(name: str) -> str:
    """通道侧便捷封装：只取剥离后的基础名（发往上游）。"""
    return image_resolution_suffix(name)[0]


def strip_image_and_search_suffixes(name: str) -> tuple[str, bool]:
    """按任意顺序循环剥离生图档位后缀与 -search，返回 (基础名, 是否带 -search)。

    两通道名归一此前固定「先 -search 后档位」的单次剥离（2026-11 第五轮）：
    "model-search-4k" 的 -search 对尾部检查不可见，档位剥离后基础名残留
    "-search" 发往上游 → 404。本助手循环剥离两种后缀直到不再变化，
    档位剥离仍以「剩余名是生图档案」为前提（文本模型的 -search 别名
    行为不变，不存在档位后缀的文本模型名原样透传）。
    """
    is_search = False
    while True:
        lowered = name.lower()
        if lowered.endswith("-search") and len(lowered) > len("-search"):
            name = name[: -len("-search")]
            is_search = True
            continue
        if (thinking := _THINK_SUFFIX.search(name)) and thinking.start() > 0:
            name = name[:thinking.start()]
            continue
        stripped = image_resolution_suffix(name)[0]
        if stripped != name:
            name = stripped
            continue
        return name, is_search


def translated_model_and_search(name: str) -> tuple[str, bool]:
    """Translated routes consume a literal final -search even when no model precedes it."""
    base, search = strip_image_and_search_suffixes(name)
    return ("", True) if name == "-search" else (base, search)


# 档位阶梯（与 resolve_image_size 的回退阶梯同序）：目录变体按 512→4K 排列。
_IMAGE_SIZE_LADDER = ("512", "1K", "2K", "4K")


def image_size_variant_ids(model_name: str) -> list[str]:
    """生图模型应在目录列出的分辨率后缀变体（含 "-"，小写，按档位阶梯排序）。

    可发现性缺口（2026-11 补齐）：请求侧 image_resolution_suffix 早已支持
    -1k/-2k/-4k/-512 别名（档位转 imageConfig.imageSize、上游名剥后缀），
    但三套模型目录都不列出这些变体——GUI 客户端（酒馆等）从 /v1/models
    下拉里选不到，能力"能用却看不见"。与 -search 变体"既支持调用、也列
    目录"的口径对齐，本函数是目录展开（OpenAI / Anthropic / Gemini 原生
    三套共用）的单一事实源。

    非生图档案、或白名单仅单档（flash-lite 只有 1K，裸名即该档，列出
    -1k 只是噪声）返回空列表。
    """
    prof = get_profile(model_name)
    if not prof.get("is_image"):
        return []
    sizes = prof.get("image_sizes") or set()
    if len(sizes) <= 1:
        return []
    return [f"-{s.lower()}" for s in _IMAGE_SIZE_LADDER if s in sizes]


def _size_param_hint(request: Any) -> Optional[str]:
    """从 OpenAI images 风格 size 推断生图档位，仅接受无歧义的意图。

    长边 ≥2048（gpt-image-1 的 2048 档）→ 就近 2K/4K；长边 ≤640
    （dall-e-2 的 512/256）→ 512。其余（1024/1536/1792）返回 None，
    保持既有默认 1K——dall-e-3 客户端按 1792 拿 1K 是今天的既定行为，
    不应因为补映射而悄悄放大 4 倍像素成本。auto/未知格式同样返回 None。
    """
    size_param = _extra(request, "size")
    if not isinstance(size_param, str):
        return None
    m = re.fullmatch(r"\s*(\d{2,5})\s*[xX×]\s*(\d{2,5})\s*", size_param)
    if not m:
        return None
    long_edge = max(int(m.group(1)), int(m.group(2)))
    if long_edge >= 3072:
        return "4K"
    if long_edge >= 2048:
        return "2K"
    if 256 <= long_edge <= 640:
        return "512"
    return None


def resolve_image_size(model_name: str, request: Any, settings: Dict[str, Any]) -> Optional[str]:
    """确定生图分辨率（大写 1K/2K/4K/512），按模型白名单校验，缺省回退。

    优先级：请求 image_size 字段 > 模型名分辨率后缀（-4k 等，2026-11）>
    OpenAI size 参数（仅 ≥2048/≤640 的明确档位意图）> 控制台设置 > 1K。
    """
    prof = get_profile(model_name)
    # A catalog can identify a new image model before its size whitelist is known.
    if not prof["is_image"] or not (sizes := prof.get("image_sizes")):
        return None
    settings = settings or {}
    raw = _extra(request, "image_size")
    if not raw:
        # 通道可能已把后缀从模型名里剥掉（发上游用基础名）；两处都查，
        # 哪边带后缀都能取到档位提示。
        raw = (
            image_resolution_suffix(model_name)[1]
            or image_resolution_suffix(getattr(request, "model", "") or "")[1]
        )
    if not raw:
        raw = _size_param_hint(request)
    if not raw:
        raw = settings.get("image_size") or "1K"
    size = str(raw).upper().replace("0.5K", "512").replace("512PX", "512")
    if size in sizes:
        return size
    # 回退：就近向下取档（4K→2K→1K→512），向下没有再向上。
    # 旧实现写成 `for cand in (...): if cand in sizes: return "1K" if "1K" in sizes else cand`，
    # 因为 1K 在所有白名单里，任何非法值都返回 1K，注释里的“优先给相近的高档”从未生效。
    ladder = ["512", "1K", "2K", "4K"]
    # 未知值回落到默认档 1K：旧实现落 idx=len-1（4K，最高档），一个越界
    # 的 extra.image_size（如 "1024x1024"/"high"）就能买到 16× 像素成本
    # （2026-10 修复；客户端可控输入不得放大成最高档）。
    idx = ladder.index(size) if size in ladder else ladder.index("1K")
    for i in range(idx, -1, -1):
        if ladder[i] in sizes:
            return ladder[i]
    for i in range(idx + 1, len(ladder)):
        if ladder[i] in sizes:
            return ladder[i]
    # Unknown future tiers cannot justify emitting an unadvertised default.
    return None


def _prompt_aspect_ratio(request: Any) -> Optional[str]:
    """从最后一条 user 消息文本里解析宽高比（--ar 优先，其次独立比例）。"""
    messages = getattr(request, "messages", None)
    if not messages:
        return None
    for msg in reversed(messages):
        if getattr(msg, "role", None) != "user":
            continue
        c = msg.content
        content = ""
        if isinstance(c, str):
            content = c
        elif isinstance(c, list):
            parts = [normalize_content_part(p) for p in c]
            content = " ".join(
                p.get("text", "") for p in parts
                if isinstance(p, dict) and p.get("type") == "text"
            )
        m = re.search(r"(?i)--ar\s*(\d+[:：]\d+)", content) or re.search(r"\b(\d+[:：]\d+)\b", content)
        return m.group(1) if m else None
    return None


def resolve_aspect_ratio(model_name: str, request: Any, settings: Dict[str, Any]) -> Optional[str]:
    """
    生图宽高比解析（两通道共用）。优先级：
    请求额外字段 aspect_ratio/ar > OpenAI size 映射 > 提示词解析 > 控制台默认，
    最后按该生图模型白名单校验；不合法则返回 None（交给模型自动决定）。
    """
    prof = get_profile(model_name)
    if not prof["is_image"]:
        return None
    settings = settings or {}
    raw = _extra(request, "aspect_ratio") or _extra(request, "ar")
    if not raw:
        size_param = _extra(request, "size")
        if isinstance(size_param, str):
            # OpenAI images 风格 size → 比例映射（含 dall-e-3 / gpt-image-1
            # 的竖横版，2026-11 补全）；“a:b” 形态继续原样透传。
            normalized = size_param.strip().lower()
            raw = _SIZE_AR_MAP.get(normalized)
            if not raw and ":" in size_param:
                raw = size_param
    if not raw:
        raw = _prompt_aspect_ratio(request)
    if not raw:
        raw = settings.get("image_aspect_ratio") or None
    return validate_aspect_ratio(model_name, raw)


def validate_aspect_ratio(model_name: str, ar: Optional[str]) -> Optional[str]:
    """校验宽高比是否在该生图模型白名单内；不在则返回 None（交给模型自动决定）。"""
    if not ar:
        return None
    prof = get_profile(model_name)
    if not prof["is_image"]:
        return None
    norm = str(ar).replace("：", ":").strip()
    return norm if norm in prof.get("image_aspect_ratios", ()) else None


def clamp_max_output_tokens(model_name: str, max_tokens: Any, is_real_stream: bool) -> Optional[int]:
    """Apply the model's single-response ceiling when the provider uses unary generation."""
    if max_tokens is None:
        return None
    try:
        value = int(max_tokens)
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    if not is_real_stream:
        ceiling = get_profile(model_name).get("max_nonstream_output_tokens")
        if isinstance(ceiling, int) and not isinstance(ceiling, bool) and value > ceiling:
            return ceiling
    return value


def capabilities_summary(model_name: str, settings: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """给控制台前端用的精简能力描述（决定显示/禁用哪些控件）。

    传入该模型生效的 settings 时，会把「采样参数处理」开关算进去，
    否则控制台显示的能力会和实际下发的参数对不上。
    """
    prof = get_profile(model_name)
    default_sampling_advice = prof.get("sampling_advice")
    if settings:
        prof = apply_sampling_policy(prof, settings)
    thinking: Dict[str, Any] = {"kind": prof["thinking_kind"]}
    if prof["thinking_kind"] == "level":
        # 按强度排序（minimal→high），不要用字典序（会排成 high, low, medium, minimal）
        thinking["levels"] = sort_levels(prof["thinking_levels"])
        thinking["can_off"] = False
    return {
        "family": prof["family"],
        "is_image": prof["is_image"],
        "thinking": thinking,
        "sampling": sorted(prof["allowed_sampling"]),
        "sampling_advice": prof.get("sampling_advice"),
        "default_sampling_advice": default_sampling_advice,
        "image_aspect_ratios": sorted(prof.get("image_aspect_ratios", set())),
        "image_sizes": sorted(prof.get("image_sizes", set())),
        "supports_search": prof["supports_search"],
        "supports_anti_truncation": supports_transport(model_name),
        "max_nonstream_output_tokens": prof.get("max_nonstream_output_tokens"),
    }
