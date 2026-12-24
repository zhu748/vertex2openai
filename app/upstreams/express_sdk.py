from functools import partial

from dataclasses import dataclass
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from models import OpenAIRequest
from generation_config import create_generation_config
from express_endpoint import express_backup_locations, resolve_express_model_path
from model_resource import parse_google_model_resource
from upstream_errors import create_openai_error_response
from anti_truncation import prepare_transport
from upstreams.base import BaseUpstream
from upstreams.request_preparation import prepare_meow_request, prepare_messages
from upstreams.express_pipeline import execute_gemini_call
from message_processing import create_gemini_prompt
from client_pool import get_pooled_express_client
from credential_config import credential_target
import model_capabilities as mc
from runtime_state import app_state
from proxy_resolver import ProxyResolveError
from proxy_failover import FailoverSDKClient, ProxyChain
from schema_validation import SchemaValidationError
from request_validation import validate_openai_request
from request_tracking import configure as track_configure
from retry_policy import is_auth_or_billing_error
from tool_policy import normalized_tool_name

LEGACY_EXPRESS_PREFIX = "[EXPRESS] "
LEGACY_PAY_PREFIX = "[PAY]"
OPENAI_DIRECT_SUFFIX = "-openai"
OPENAI_SEARCH_SUFFIX = "-openaisearch"

# 日志掩码统一用 express_key_probe.mask_key（2026-11 审查收敛：原先两处
# 平行实现，短 Key 的掩码口径还不一致——空值 "(空)" vs "****"）。
from express_key_probe import mask_key  # noqa: E402
from logger import log


# 公开模型名归一入口（routes/claude_api.py 直接导入，无需跨模块引用私有名）。
def normalize_model_name(model_name: str) -> tuple[str, bool, str | None]:
    base_model_name, _ = mc.split_model_alias(model_name)
    if base_model_name == LEGACY_EXPRESS_PREFIX.strip():
        return "", False, "模型名称不能为空。"

    if base_model_name.startswith(LEGACY_EXPRESS_PREFIX):
        base_model_name = base_model_name[len(LEGACY_EXPRESS_PREFIX) :].strip()

    if base_model_name.startswith(LEGACY_PAY_PREFIX):
        return (
            base_model_name,
            False,
            "当前版本已经移除 Pay/Service Account 模式，请改用 Express Mode 模型名称。",
        )

    if base_model_name.endswith(OPENAI_SEARCH_SUFFIX) or base_model_name.endswith(OPENAI_DIRECT_SUFFIX):
        return (
            base_model_name,
            False,
            "当前版本已经移除 -openai/-openaisearch 直连上游路径，请直接使用普通模型名或 -search 模型名。",
        )

    base_model_name, is_grounded_search = mc.translated_model_and_search(base_model_name)

    if not base_model_name.strip():
        return base_model_name, False, "模型名称不能为空。"

    return base_model_name, is_grounded_search, None


def _qualified_search_alias(requested_model: str, base_model: str) -> str | None:
    """Recognize only the exact qualified name and one ordinary Search suffix."""
    model = requested_model.strip()
    if (base_model.startswith("projects/") and model.lower().endswith("-search")
            and model[:-len("-search")] == base_model and parse_google_model_resource(base_model) is not None):
        return model
    return None


def _build_thinking_config(
    base_model_name: str,
    request: OpenAIRequest,
    prefill_active: bool = False,
    *,
    settings: dict | None = None,
) -> dict | None:
    """按模型能力档案 + 控制台设置 + 单次请求构建思考配置（SDK 线格式）。
    生图模型同样下发 thinking_level（三模型默认 HIGH，用户决策 2026-10-13）。"""
    if settings is None:
        settings = app_state.get_model_settings(base_model_name)
    t = mc.resolve_thinking(base_model_name, request, settings, prefill_active=prefill_active)
    if t.get("mode") is None:
        return None

    thinking_config = {"include_thoughts": t.get("include_thoughts", True)}

    if t["mode"] == "level":
        # REST 线格式 thinkingLevel 是大写枚举名（LOW/MEDIUM/HIGH/…）。
        # 合法枚举名 SDK 会归一成枚举值，wire 输出与原先小写完全一致；
        # XHIGH（4 Neon / Hydrogen 第四档，2026-11 官方新增）在锁定的
        # google-genai 2.31.0 枚举表里还没有——小写会被原样透传成 "xhigh"，
        # 服务端大写枚举校验有 400 风险，故统一转大写（XHIGH 裸透传，
        # SDK 仅发一次无害 UserWarning，升级依赖后自动归一）。
        thinking_config["thinking_level"] = t["level"].upper()

    if app_state.get_setting("debug_outbound", False):
        log.info(f"[出站调试] Express 通道 模型={base_model_name} thinkingConfig={thinking_config}")

    return thinking_config


_ENDPOINT_LOGGED = False


def _log_resolved_endpoint(client: Any) -> None:
    """把 SDK 实际解析出的上游端点打进日志（每进程一次）。

    为什么需要它：Express（api_key）模式下**无法**指定 location——SDK 里
    project/location 与 api_key 互斥，硬传会 `ValueError: Project/location and
    API key are mutually exclusive`。SDK 解析出的 base_url 就是**全局端点**
    https://aiplatform.googleapis.com/ ，project/location 均为 None，请求 URL 里
    根本没有 location 段。因此报错信息里出现的 `locations/xxx` 区域是 **Google 后端
    为该 Key 自行路由**的结果，不是本代理选的，客户端侧无从指定。
    打印出来便于随时核实（尤其怀疑"被路由到冷门区域"时）。
    """
    global _ENDPOINT_LOGGED
    if _ENDPOINT_LOGGED:
        return
    _ENDPOINT_LOGGED = True
    try:
        api = client._api_client
        base_url = getattr(api._http_options, "base_url", None)
        api_version = getattr(api._http_options, "api_version", None)
        scope = (
            "全局端点（URL 无 location 段）"
            if base_url == "https://aiplatform.googleapis.com/"
            else "自定义/区域端点"
        )
        log.info(
            f"🌐 [上游端点] 标准模式解析结果：base_url={base_url} api_version={api_version} "
            f"project={api.project} location={api.location} → {scope}。"
            "Express Key 模式下具体区域由 Google 后端路由，无法在客户端指定"
            "（如需强制指向某端点，可设环境变量 VERTEX_BASE_URL）。"
        )
    except (AttributeError, TypeError) as e:
        log.warn(f"[上游端点] 读取端点解析结果失败（不影响调用）：{e}")


class ExpressSDKUpstream(BaseUpstream):
    """
    官方 API Key Express Mode 渠道处理器
    封装了原有的多密钥切匙、代理挂载以及 SDK 运行时调用
    """

    async def chat_completions(self, request_obj: OpenAIRequest, fastapi_request: Request, *, credential_record: dict=None) -> Response:
        track_configure(channel="express")
        admitted = self._admit_express_request(request_obj, fastapi_request, credential_record)
        if isinstance(admitted, JSONResponse):
            return admitted
        base_model_name, is_grounded_search, key_record = admitted
        express_key_manager_instance = fastapi_request.app.state.express_key_manager

        express_api_key = key_record["key"]
        # The token outlives a rebuilt SDK facade but never leaves this generation.
        pin_identities = {express_api_key: object()}

        def pin_route_identity() -> object:
            return pin_identities[express_api_key]

        track_configure(project_id=key_record.get("project_id", ""),
                        credential_target=credential_target("express", key_record))
        _inj_settings = app_state.get_model_settings(base_model_name)
        # 多账号：location 钉定用**这个 Key 自己的**项目，而不是 Cookie 通道的全局项目
        model_to_call = resolve_express_model_path(
            base_model_name, _inj_settings, key_project_id=key_record.get("project_id", "")
        )
        # The request owns the ordered route, while the pool owns reusable
        # clients for each selected outlet. No per-call client is closed here.
        async def client_for(record: dict):
            return await FailoverSDKClient(
                ProxyChain(record).bind_to_generation(),
                lambda raw, resolved: get_pooled_express_client(record["key"], raw),
            ).prepare()

        try:
            # Resolve protocol bridges asynchronously and skip failed candidates.
            client_to_use = await client_for(key_record)
        except ProxyResolveError as e:
            log.error(f"❌ [出站代理] {e}")
            return JSONResponse(
                status_code=502,
                content=create_openai_error_response(502, f"出站代理不可用：{e}", "proxy_error"),
            )
        if client_to_use.chain.current:
            client_to_use.chain.log_current()
        _log_resolved_endpoint(client_to_use)
        log.info(f"[上游端点] 使用官方 Gemini Express Mode SDK 调用模型 {base_model_name}。")
        if model_to_call != base_model_name:
            log.info(f"[上游端点] 已钉定 location：{model_to_call}")

        generation = self._prepare_generation(
            request_obj, base_model_name, is_grounded_search, settings=_inj_settings,
            route_path=getattr(getattr(fastapi_request, "scope", {}).get("route"), "path", None),
        )

        # 本轮请求内已被隔离的坏凭证（鉴权失败/欠费）
        dead_keys: set = set()

        async def retry_target_factory(error: Exception=None):
            # A newly selected proxy must be warmed asynchronously as well.
            nonlocal express_api_key, key_record, client_to_use
            # 坏凭证（鉴权失败/欠费）当轮硬隔离：同一把 Key 重试只会得到
            # 相同结果，全部 Key 隔离完后返回 None，由上层结束本通道重试
            # （并交给跨通道兜底，对齐上游 dead_targets 语义）。
            if error is not None and is_auth_or_billing_error(error):
                dead_keys.add(express_api_key)
            record = express_key_manager_instance.get_express_record(
                exclude_key=express_api_key,
                exclude_keys=frozenset(dead_keys) or None,
            )
            if record is None:
                return None
            if (any(record.get(k) != key_record.get(k) for k in
                    ("key", "project_id", "proxy_ref"))
                    or client_to_use.chain.stale_for(record)):
                client_to_use = await client_for(record)
            key_record = record
            express_api_key = record["key"]
            pin_identities.setdefault(express_api_key, object())
            model_path = resolve_express_model_path(
                base_model_name, _inj_settings, key_project_id=record.get("project_id", "")
            )
            track_configure(project_id=record.get("project_id", ""),
                            credential_target=credential_target("express", record))
            return (
                client_to_use,
                model_path,
                base_model_name if model_path != base_model_name else None,
            )

        def _describe_current_credential() -> str:
            """红色告警用：定位到具体哪把 Key（序号 + 掩码 + 项目）。"""
            idx = None
            get_records = getattr(express_key_manager_instance, "get_records", None)
            if callable(get_records):
                try:
                    all_records = get_records()
                    idx = next((i for i, r in enumerate(all_records)
                                if r.get("key") == express_api_key), None)
                except Exception as exc:
                    log.debug(f"[上游端点] 读取 Express Key 列表失败，按当前 Key 描述（不影响定位）：{exc}")
                    idx = None
            pos = f"第 {idx + 1} 个" if idx is not None else "当前"
            pid = (key_record or {}).get("project_id") or "未绑定"
            return f"{pos} Express API Key（{mask_key(express_api_key)} | 项目={pid}）"

        # 传入真实模型名：create_gemini_prompt 需要它来判断是否对缺失的思考签名
        # 启用官方哨兵（仅 Gemini 3.x 强校验，见 thought_signatures.resolve_tool_call_signature）
        prompt_func = partial(create_gemini_prompt, model_name=base_model_name)
        if generation.request_obj._completion_target == "responses":
            prompt_func = partial(prompt_func, literal_text=True)

        return await execute_gemini_call(
            client_to_use,
            model_to_call,
            prompt_func,
            generation.gen_config_dict,
            generation.request_obj,
            fastapi_request=fastapi_request,
            prefill_text=generation.prefill_text,
            # 钉定路径万一不对（Project ID 与 Key 不同项目、该区域没有此模型），
            # 自动退回裸模型名重试一次。退回重试复用同一个池化客户端
            # （同 Key 同签名 → 同实例，零额外开销）。
            fallback_model=(base_model_name if model_to_call != base_model_name else None),
            fallback_client_factory=(lambda: client_to_use),
            retry_target_factory=retry_target_factory,
            text_transport=generation.text_transport,
            credential_describer=_describe_current_credential,
            bind_signature_replay=True,
            pin_route_identity=pin_route_identity,
            backup_locations=express_backup_locations(_inj_settings),
        )

    def _admit_express_request(self, request_obj: OpenAIRequest, fastapi_request: Request,
                                   credential_record: dict | None) -> Response | tuple[str, bool, dict]:
        """协议校验、模型名归一与 Key 选择；任一前置条件不满足时返回对应的错误响应。"""
        try:
            validate_openai_request(request_obj, sdk_schema=True)
        except SchemaValidationError as exc:
            return JSONResponse(
                status_code=400,
                content=create_openai_error_response(400, str(exc), "invalid_request_error"),
            )

        manager = fastapi_request.app.state.express_key_manager

        base_model_name, is_grounded_search, model_error = normalize_model_name(request_obj.model)
        if model_error:
            log.error(f"❌ [模型名称] {model_error} 收到的模型名：{request_obj.model}")
            return JSONResponse(
                status_code=400,
                content=create_openai_error_response(400, model_error, "invalid_request_error"),
            )

        key_record = credential_record or manager.get_express_record()
        if not key_record:
            # Only distinguish an empty pool on failure. The normal path selects once.
            error_msg = "没有可用的 Express API Key。"
            if manager.get_total_keys() == 0:
                error_msg = (
                    "未配置任何 Express API Key，无法调用 Gemini Express Mode"
                    "（请在控制台「通道与凭证」页添加，或设环境变量 VERTEX_EXPRESS_API_KEY）。"
                )
            log.error(f"[密钥配置] {error_msg}")
            return JSONResponse(
                status_code=401,
                content=create_openai_error_response(401, error_msg, "authentication_error"),
            )

        return base_model_name, is_grounded_search, key_record

    def _prepare_generation(self, request_obj: OpenAIRequest, base_model_name: str, is_grounded_search: bool,
                            *, settings: dict, route_path: str | None) -> "_ExpressGeneration":
        """消息准备、传输桥与生成参数装配（含搜索工具、思考配置与出站调试输出）；只装配，不发请求。"""
        profile = mc.get_profile(base_model_name)

        # The qualified Search row may own distinct generation settings.
        # Use its existing defaults snapshot for injection and thinking too,
        # but leave location, retries, and synthetic-alias admission on base.
        search_alias = _qualified_search_alias(request_obj.model, base_model_name)
        search_settings = None
        generation_policy = settings
        if search_alias:
            search_settings, exact_row = app_state.get_model_settings_with_owner(search_alias)
            if exact_row:
                generation_policy = search_settings
        meow_prepared = prepare_meow_request(
            request_obj,
            base_model_name,
            generation_policy,
            is_image=profile["is_image"],
            is_search=is_grounded_search,
            native_stream=True,
            preserve_exact_empty_thought=route_path == "/v1/chat/completions",
        )
        if meow_prepared is not None:
            request_obj, text_transport = meow_prepared
            prefill_text, prefill_active = "", False
        else:
            request_obj, prefill_text, prefill_active = prepare_messages(
                request_obj, profile, generation_policy
            )

            # Only Chat exposes this exact Part extension. Claude's shared SDK
            # adapter must retain its existing buffered block ordering.
            request_obj, text_transport = prepare_transport(
                request_obj,
                base_model_name,
                settings,
                search=is_grounded_search,
                # Record request/model eligibility; the actual SDK method is chosen
                # after prompt preparation, which may span a Console settings save.
                native_stream=True,
                prefill=prefill_active or bool(prefill_text),
                preserve_exact_empty_thought=route_path == "/v1/chat/completions",
            )
        # Only identical lookup keys share the prepared sampling defaults. Aliases
        # may own a distinct raw row; the final method still owns any unary output ceiling.
        sampling = settings if not profile["is_image"] and request_obj.model.strip() == base_model_name else None
        gen_config_dict = create_generation_config(
            request_obj, settings=search_settings, sampling=sampling, defer_stream_ceiling=True
        )
        # The translated endpoint owns this terminal and output budget. Do not
        # let the SDK consume CONTINUATION by issuing a second generation.
        gen_config_dict["automatic_continuation"] = False
        thinking_config = _build_thinking_config(
            base_model_name, request_obj, prefill_active=prefill_active, settings=generation_policy
        )
        if thinking_config:
            gen_config_dict["thinking_config"] = thinking_config

        _tools_disabled = (
            isinstance(request_obj.tool_choice, str) and request_obj.tool_choice.lower() == "none"
        )
        if is_grounded_search and profile["supports_search"] and not _tools_disabled:
            search_tool = {"google_search": {}}
            if "tools" in gen_config_dict and isinstance(gen_config_dict["tools"], list):
                if search_tool not in gen_config_dict["tools"]:
                    gen_config_dict["tools"].append(search_tool)
            else:
                gen_config_dict["tools"] = [search_tool]
            log.info(f"[搜索增强] 已为模型 {base_model_name} 启用 Google Search 工具。")

        if request_obj.tools or is_grounded_search or "tools" in gen_config_dict:
            functions = [item["name"] for tool in gen_config_dict.get("tools", [])
                         for item in tool.get("function_declarations", [])]
            search_enabled = any("google_search" in tool for tool in gen_config_dict.get("tools", []))
            choice_label = (normalized_tool_name(request_obj.tool_choice)
                            if isinstance(request_obj.tool_choice, dict) else request_obj.tool_choice or "auto")
            log.info(f"[Express 工具] 函数声明：{'、'.join(functions[:5]) or '无'}"
                  f" | 内建搜索：{'启用' if search_enabled else '关闭'}"
                  f" | tool_choice={choice_label}。")

        if app_state.get_setting("debug_outbound", False):
            _dbg = {
                k: v
                for k, v in gen_config_dict.items()
                if k
                in (
                    "temperature",
                    "top_p",
                    "top_k",
                    "candidate_count",
                    "max_output_tokens",
                    "stop_sequences",
                    "thinking_config",
                    "response_modalities",
                    "image_config",
                )
            }
            log.info(f"🔎 [出站调试] Express 通道 候选生成参数（输出上限按最终调用方式裁剪）={_dbg}")

        return _ExpressGeneration(
            request_obj=request_obj, prefill_text=prefill_text, prefill_active=prefill_active,
            text_transport=text_transport, gen_config_dict=gen_config_dict,
        )


@dataclass(frozen=True)
class _ExpressGeneration:
    """`_prepare_generation` 的产物：装配完成、可直接交给 execute_gemini_call 的一组对象。"""

    request_obj: OpenAIRequest
    prefill_text: str
    prefill_active: bool
    text_transport: Any
    gen_config_dict: dict[str, Any]
