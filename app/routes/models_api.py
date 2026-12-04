import time
from typing import Optional
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from auth import extract_candidate_key, is_anthropic_client, validate_api_key
from catalog_availability import CatalogAvailability
from catalog_pagination import CatalogPageError, anthropic_model_page
from model_loader import get_express_models
from protocol_errors import ClaudeAPIError, claude_error
from runtime_state import app_state
from translated_catalog import anthropic_models_data, translated_variants

router = APIRouter()


async def get_models_api_key(
    fastapi_request: Request,
    authorization: Optional[str] = Header(None),
    x_api_key: Optional[str] = Header(None, alias="x-api-key"),
    x_goog_api_key: Optional[str] = Header(None, alias="x-goog-api-key"),
) -> str:
    """模型目录鉴权依赖：提取候选 Key（Bearer / x-api-key / x-goog-api-key / ?key=）
    并就地完成有效性校验——只有这里能同时看到请求头，从而按客户端协议选择错误
    形状：Anthropic 客户端要 {"type":"error",...}（经 ClaudeAPIError 全局处理器），
    OpenAI 客户端保持原有 detail 形状。

    单测直调路由时依赖被整体绕过，与旧版 get_api_key 的行为契约一致。"""
    candidate = extract_candidate_key(
        fastapi_request, authorization=authorization or "",
        x_api_key=x_api_key or "", x_goog_api_key=x_goog_api_key or "")
    anthropic = is_anthropic_client(fastapi_request)
    if not candidate:
        if anthropic:
            raise ClaudeAPIError(claude_error(
                401, "authentication_error",
                "缺少 API Key：请传入 x-api-key 或 Authorization: Bearer 请求头。"))
        raise HTTPException(
            status_code=401,
            detail="缺少 API Key，请在请求头中传入 Authorization: Bearer YOUR_API_KEY。",
        )
    if not validate_api_key(candidate):
        if anthropic:
            raise ClaudeAPIError(claude_error(401, "authentication_error", "API Key 无效。"))
        raise HTTPException(status_code=401, detail="API Key 无效。")
    return candidate


@router.get("/v1/models")
async def list_models(fastapi_request: Request, api_key: str = Depends(get_models_api_key)):
    express_key_manager_instance = fastapi_request.app.state.express_key_manager

    # Anthropic 客户端：返回 Anthropic List Models 格式（claude 别名 + Gemini 模型）
    if is_anthropic_client(fastapi_request):
        data = await anthropic_models_data(express_key_manager_instance)
        try:
            page = anthropic_model_page(data["data"], fastapi_request.query_params)
        except CatalogPageError as exc:
            return claude_error(400, "invalid_request_error", str(exc))
        return JSONResponse(content=page)

    return {"object": "list", "data": await openai_model_entries(express_key_manager_instance)}


@router.get("/v1/models/{model_id:path}")
async def retrieve_model(model_id: str, fastapi_request: Request,
                         api_key: str = Depends(get_models_api_key)):
    """单模型检索（Anthropic models.retrieve / OpenAI models.retrieve 双格式）。

    Anthropic SDK 与 claude-code-router 等客户端在启动时会拉取并逐个检索
    模型元数据；找不到时 Anthropic 客户端要 not_found_error 形状，
    OpenAI 客户端保持 HTTPException detail 形状（与列表端点同口径）。
    检索范围与各自列表口径完全一致：Anthropic 侧 claude 别名 + Gemini 模型，
    OpenAI 侧含 -search / 抗截断后缀的展开目录。
    已配置的资源 ID 可包含斜杠；ASGI 路径已解码，仍只做精确目录匹配，
    不解析项目、不回退到裸模型名，也不影响原生 POST 路由。
    """
    express_key_manager_instance = fastapi_request.app.state.express_key_manager

    if is_anthropic_client(fastapi_request):
        data = await anthropic_models_data(express_key_manager_instance)
        for entry in data.get("data") or []:
            if isinstance(entry, dict) and entry.get("id") == model_id:
                return entry
        raise ClaudeAPIError(claude_error(
            404, "not_found_error", f"model: {model_id} not found"))

    if entries := await openai_model_entries(express_key_manager_instance, model_id=model_id):
        return entries[0]
    raise HTTPException(
        status_code=404,
        detail=f"The model '{model_id}' does not exist or you do not have access to it.")


async def openai_model_entries(express_key_manager_instance, *, model_id: str | None = None) -> list[dict]:
    """OpenAI 格式模型目录（列表 /v1/models 与检索 /v1/models/{id} 共用）。"""
    availability = CatalogAvailability.read(app_state, express_key_manager_instance)
    if not availability.has_translated_route:
        return []
    raw_models = await get_express_models()

    if model_id is not None:
        # Published variants retain the exact configured root and only append
        # suffixes. Keep potential owners in catalog order; a prefix alone
        # neither establishes eligibility nor makes an ID a published alias.
        raw_models = [root for root in raw_models if model_id.startswith(root)]
        if not raw_models:
            return []

    roots: dict[str, str] = {}
    for root, variant in translated_variants(raw_models, availability, app_state.get_settings()):
        if model_id is None:
            roots.setdefault(variant, root)
        elif variant == model_id:
            roots[variant] = root
            break  # same first owner as the full list's setdefault
    created = int(time.time())
    return [{"id": variant, "object": "model", "created": created, "owned_by": "google",
             "permission": [], "root": roots[variant], "parent": None} for variant in sorted(roots)]
