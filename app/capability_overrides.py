"""按模型的能力覆盖（来自模型清单里的 ``capability_overrides``）。

`model_loader` 负责加载与刷新模型清单，`model_capabilities` 负责计算模型
档案；两者互不依赖，只通过本模块的只读来源衔接：`model_loader` 在导入时
用 `set_override_source` 登记一个「返回当前覆盖表」的函数（清单已装载读
缓存，未装载读本地清单），档案计算时经 `get_capability_override` 取值。
"""

from __future__ import annotations

from typing import Any, Callable

_OverrideSource = Callable[[], dict[str, dict[str, Any]]]
_source: _OverrideSource | None = None


def set_override_source(source: _OverrideSource) -> None:
    """登记覆盖表来源；传入 None 可解除登记（测试复位用）。"""
    global _source
    _source = source


def get_capability_override(model_name: str) -> dict[str, Any] | None:
    """返回某个模型的能力覆盖（拷贝），没有来源或没有该模型时返回 None。"""
    key = (model_name or "").strip().lower()
    if not key or _source is None:
        return None
    capabilities = _source().get(key)
    return dict(capabilities) if isinstance(capabilities, dict) else None
