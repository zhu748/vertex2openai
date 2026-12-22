"""Authenticated, revision-checked console operations. No raw URLs in receipts."""
import asyncio
from typing import Literal

from console_auth import require_auth
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from proxy_import import MAX_IMPORT_BYTES
from proxy_pool import PoolConflict, ProxyPool
from pydantic import BaseModel, ConfigDict, Field
from runtime_state import app_state

router = APIRouter(dependencies=[Depends(require_auth)])
NO_STORE = {"Cache-Control": "no-store"}


class Revision(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    revision: str = Field(max_length=64)


class AddNodes(Revision):
    text: str = Field(default="", max_length=MAX_IMPORT_BYTES)
    name: str = Field(default="", max_length=80)
    source: str = Field(default="", max_length=128)
    scheme: Literal["socks5", "socks5h", "http", "https", "socks4"] = "socks5"


class EditNode(Revision):
    text: str = Field(default="", max_length=16384)
    name: str | None = Field(default=None, max_length=80)
    enabled: bool | None = None


class PoolSettings(Revision):
    auto_assign: bool | None = None
    order: list[str] | None = Field(default=None, max_length=32)


class Binding(Revision):
    refs: list[str]
    mode: Literal["fixed", "random", "global", "direct", "custom"]
    node: str = ""


class Assignment(Revision):
    refs: list[str] = Field(default_factory=list)
    delete_id: str = ""
    plan: dict[str, str] = Field(default_factory=dict)


async def _apply(op, body, node_id=""):
    try:
        result = await asyncio.to_thread(ProxyPool(app_state).change, op, body, node_id)
    except PoolConflict as exc:
        return JSONResponse({"error": str(exc)}, status_code=409, headers=NO_STORE)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400, headers=NO_STORE)
    return JSONResponse(result, headers=NO_STORE)


@router.get("/api/proxies")
def list_proxies():
    return JSONResponse(ProxyPool(app_state).snapshot(), headers=NO_STORE)


@router.post("/api/proxies")
async def add_proxies(body: AddNodes):
    return await _apply("add", body)


@router.patch("/api/proxies")
async def pool_settings(body: PoolSettings):
    return await _apply("settings", body)


@router.patch("/api/proxies/{node_id}")
async def edit_proxy(node_id: str, body: EditNode):
    return await _apply("edit", body, node_id)


@router.patch("/api/proxy-bindings")
async def bind_proxy(body: Binding):
    return await _apply("bind", body)


@router.post("/api/proxies/preview")
async def preview_assignments(body: Assignment):
    return await _apply("preview", body)


@router.post("/api/proxies/apply")
async def apply_assignments(body: Assignment):
    return await _apply("apply", body)
