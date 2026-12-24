"""Check source ownership and import direction without importing the application.

门禁覆盖：
- 叶子模块反向依赖（LEAF_BOUNDARIES）与仅允许指定调用方的模块（ADAPTER_ONLY）；
- 跨模块私有名引用（绝对/相对 `from ... import _x`、`mod._x`、`getattr(mod, "_x")`）；
- 模块加载期导入环（`if TYPE_CHECKING:` 与 `if typing.TYPE_CHECKING:` 视为类型注解解环）；
- 边界表自身完整性（key、ADAPTERS、ADAPTER_ONLY 调用方都存在）；
- `app/__init__.py` 不得导入应用模块；
- `main.py` 的 `include_router` 覆盖全部 `routes/*.py`；
- 静态 JS 与模板无孤儿、模板引用的静态资源都存在。
"""

import ast
import re
import sys
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app"
ADAPTERS = (
    "routes",
    "upstreams.express_pipeline",
    "upstreams.cookie_proxy",
    "upstreams.cookie_native",
    "upstreams.express_sdk",
)

# 零依赖叶子模块一律不得反向依赖的上层：适配器、通道编排、交付/状态与入口。
LEAF_UPPER = (
    *ADAPTERS,
    "upstreams",
    "channel_dispatch",
    "resumable",
    "runtime_state",
    "streaming",
    "admission",
    "middleware",
    "lifecycle",
    "main",
)

# 2026-12 补齐的 20 个零依赖叶子模块（当前仅依赖标准库/第三方或更底层叶子）。
# 新增无应用内依赖的模块时，把它加入此表并确认不会导入 LEAF_UPPER。
LEAF_MODULES = (
    "anti_truncation_rules",
    "capability_overrides",
    "catalog_pagination",
    "console_assets",
    "curl_transport",
    "failed_request_bodies",
    "image_client_pool",
    "json_encoding",
    "model_resource",
    "native_sdk_view",
    "protojson",
    "proxy_config",
    "proxy_tls",
    "replay_event",
    "sdk_provider_envelope",
    "sdk_sse",
    "signature_destination",
    "signature_store",
    "stream_cleanup",
    "wire_size",
)

LEAF_BOUNDARIES = {
    "protocol_errors": ("request_errors", "request_ingress", *ADAPTERS, "upstreams"),
    "request_errors": ("routes", "upstreams"),
    "request_ingress": ("routes", "upstreams"),
    "model_settings": ("runtime_state", "routes", "upstreams"),
    "translated_catalog": ("routes", "upstreams"),
    "credential_repository": ("routes", "upstreams"),
    "log_stream": ("logger", "runtime_state", "request_tracking", *ADAPTERS),
    "model_catalog": ("anti_truncation", "runtime_state", "model_loader", *ADAPTERS),
    "proxies.protocols": ("proxy_resolver", "proxy_failover", *ADAPTERS),
    "upstreams.cookie_transport": ADAPTERS,
    "upstreams.express_response": ADAPTERS,
    "streaming": ("admission", "native_sse", "routes", "upstreams"),
    "message_processing": ("runtime_state", "routes", "upstreams"),
    **{module: LEAF_UPPER for module in LEAF_MODULES},
}

# 仅允许指定调用方使用的模块。
# meow_wrapper（小猫工具协议套壳）由 Express/Cookie 双通道适配器、两通道共用的
# 请求准备（upstreams.request_preparation）以及控制台预览（routes.console_lab）调用。
ADAPTER_ONLY = {
    "meow_wrapper": {
        "upstreams.express_sdk",
        "upstreams.cookie_proxy",
        "upstreams.request_preparation",
        "routes.console_lab",
        "routes.claude_api",
    },
}

_STATIC_REF = re.compile(r"/static/([A-Za-z0-9_.\-]+)")


def _relative_base(module, node, packages):
    """把 `from .m import x` 的 base 解析为 app 内模块路径。"""
    target = node.module or ""
    if not node.level:
        return target
    package = module if module in packages else module.rpartition(".")[0]
    parts = package.split(".")
    parent = parts[: len(parts) - node.level + 1]
    return ".".join([*parent, *([target] if target else [])])


def imported_modules(node, module, packages):
    if isinstance(node, ast.Import):
        return [item.name for item in node.names]
    if isinstance(node, ast.ImportFrom):
        target = _relative_base(module, node, packages)
        return [target, *(f"{target}.{item.name}" for item in node.names)]
    return []


def _attribute_chain(node):
    """`a.b.c` → ["a", "b", "c"]；不是纯 Name/Attribute 链时返回 None。"""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    parts.reverse()
    return parts


def _resolve_target(chain, bindings, *, drop_last):
    base = bindings.get(chain[0])
    if base is None:
        return None
    attrs = chain[1:-1] if drop_last else chain[1:]
    return ".".join([base, *attrs])


def module_bindings(module, tree, trees, packages=frozenset()):
    """本模块内绑定到 app 内其他模块的局部名：`import a.b [as x]` / `from a import b [as x]`。

    `import a.b` 在 Python 中绑定的是顶层包名 `a`，因此只登记 `a -> a`；
    访问 `a.b._x` 时由属性链解析到 `a.b`。仅登记 app 内模块/包，避免把
    标准库或第三方模块的私有属性误报为封装泄漏。
    """
    bindings = {}
    known = set(trees) | set(packages)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                root = item.name.split(".", 1)[0]
                if item.name not in known and root not in known:
                    continue
                if item.asname:
                    bindings[item.asname] = item.name
                else:
                    bindings[root] = root
        elif isinstance(node, ast.ImportFrom):
            base = _relative_base(module, node, packages)
            for item in node.names:
                if item.name == "*":
                    continue
                target = f"{base}.{item.name}" if base else item.name
                if target in known:
                    bindings[item.asname or item.name] = target
    return bindings


def _is_private(name):
    return name.startswith("_") and not name.startswith("__")


def _getattr_private_target(node, bindings):
    if not (
        isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) >= 2
    ):
        return None
    name = node.args[1]
    if not (
        isinstance(name, ast.Constant)
        and isinstance(name.value, str)
        and _is_private(name.value)
    ):
        return None
    chain = _attribute_chain(node.args[0])
    return _resolve_target(chain, bindings, drop_last=False) if chain else None


def private_imports(trees, packages=frozenset()):
    """跨模块引用下划线私有名即封装泄漏：`from m import _x`、`m._x`、`getattr(m, "_x")`。

    覆盖绝对与相对导入；只检查 app 内的模块级导入与模块属性。测试替身和实例
    私有属性不在扫描范围内（未绑定到 app 模块的对象不会进入 bindings）。
    """
    errors = []
    for module, tree in trees.items():
        bindings = module_bindings(module, tree, trees, packages)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                base = _relative_base(module, node, packages)
                if base not in trees:
                    continue
                for item in node.names:
                    if _is_private(item.name):
                        errors.append(
                            f"{module}:{node.lineno} imports private {base}.{item.name}"
                        )
            elif isinstance(node, ast.Attribute):
                if not _is_private(node.attr):
                    continue
                chain = _attribute_chain(node)
                target = _resolve_target(chain, bindings, drop_last=True) if chain else None
                if target and target != module:
                    errors.append(
                        f"{module}:{node.lineno} accesses private {target}.{node.attr}"
                    )
            elif isinstance(node, ast.Call):
                target = _getattr_private_target(node, bindings)
                if target and target != module:
                    errors.append(
                        f"{module}:{node.lineno} accesses private {target}.{node.args[1].value} via getattr"
                    )
    return errors


def type_checking_names(tree):
    """收集本模块里代表 `typing.TYPE_CHECKING` 的名字与 typing 模块别名。"""
    names = {"TYPE_CHECKING"}
    typing_modules = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                if item.name == "typing":
                    typing_modules.add(item.asname or "typing")
        elif (
            isinstance(node, ast.ImportFrom)
            and not node.level
            and node.module == "typing"
        ):
            for item in node.names:
                if item.name == "TYPE_CHECKING":
                    names.add(item.asname or "TYPE_CHECKING")
    return names, typing_modules


def _is_type_checking(test, names, typing_modules):
    if isinstance(test, ast.Name):
        return test.id in names
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING" and (
            not typing_modules
            or (isinstance(test.value, ast.Name) and test.value.id in typing_modules)
        )
    return False


def eager_imports(tree, module, packages):
    """Imports executed while loading a module; function bodies are lazy.

    `if TYPE_CHECKING:` / `if typing.TYPE_CHECKING:` 块在运行期恒为假，其中的
    import 不构成加载期依赖——类型注解解环的标准手段（QUA-P2-5 注解引入），
    不计入环检测。
    """
    names, typing_modules = type_checking_names(tree)
    yield from _eager_imports(tree, module, packages, names, typing_modules)


def _eager_imports(node, module, packages, names, typing_modules):
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if isinstance(child, ast.If) and _is_type_checking(
            child.test, names, typing_modules
        ):
            continue
        yield from imported_modules(child, module, packages)
        yield from _eager_imports(child, module, packages, names, typing_modules)


def dependency_cycles(graph):
    seen, active, cycles = set(), [], []

    def visit(module):
        if module in active:
            cycles.append(active[active.index(module) :] + [module])
            return
        if module in seen:
            return
        seen.add(module)
        active.append(module)
        for target in sorted(graph[module]):
            visit(target)
        active.pop()

    for module in sorted(graph):
        visit(module)
    return cycles


def check_adapter_only(trees, packages=frozenset()):
    """限制只有白名单调用方可以导入 ADAPTER_ONLY 里的模块。"""
    errors = []
    for module, tree in trees.items():
        for node in ast.walk(tree):
            for target in imported_modules(node, module, packages):
                for owner, allowed in ADAPTER_ONLY.items():
                    if target != owner and not target.startswith(owner + "."):
                        continue
                    if module not in allowed:
                        errors.append(
                            f"{module}:{node.lineno} imports {owner} outside allowed callers "
                            f"({', '.join(sorted(allowed))})"
                        )
    return errors


def check_boundary_table(trees, packages=frozenset()):
    """边界表必须只引用真实存在的模块/包，避免表项悄悄失效。"""
    known = set(trees) | set(packages)
    errors = [
        f"LEAF_BOUNDARIES key missing from app: {module}"
        for module in sorted(LEAF_BOUNDARIES.keys() - known)
    ]
    errors.extend(
        f"ADAPTERS entry missing from app: {adapter}"
        for adapter in ADAPTERS
        if adapter not in known
    )
    for module, prefixes in LEAF_BOUNDARIES.items():
        for prefix in prefixes:
            if prefix not in known:
                errors.append(f"LEAF_BOUNDARIES[{module}] unknown upper layer: {prefix}")
    for module, allowed in ADAPTER_ONLY.items():
        if module not in known:
            errors.append(f"ADAPTER_ONLY module missing from app: {module}")
        for caller in sorted(allowed - known):
            errors.append(f"ADAPTER_ONLY[{module}] unknown caller: {caller}")
    return errors


def check_modules(trees, packages=frozenset()):
    errors = [f"Missing owned module: {module}" for module in sorted(LEAF_BOUNDARIES.keys() - trees.keys())]
    errors.extend(private_imports(trees, packages))
    errors.extend(check_adapter_only(trees, packages))
    for module, tree in trees.items():
        forbidden = ("routes",) if module.startswith("routes.") else LEAF_BOUNDARIES.get(module, ())
        if not forbidden:
            continue
        # Direction matters even for lazy imports: a leaf should not call its adapter.
        for node in ast.walk(tree):
            for target in imported_modules(node, module, packages):
                if any(
                    target == prefix or target.startswith(prefix + ".")
                    for prefix in forbidden
                ):
                    errors.append(
                        f"{module}:{node.lineno} imports upper-layer {target}"
                    )
    graph = {
        # A package's `from . import child` names the package itself as well.
        # Reusing that module object is not an inter-module dependency cycle.
        name: (set(eager_imports(tree, name, packages)) & trees.keys()) - {name}
        for name, tree in trees.items()
    }
    errors.extend(
        "Import cycle: " + " -> ".join(cycle) for cycle in dependency_cycles(graph)
    )
    return errors


def check_app_init(trees, packages=frozenset(), app_dir=APP):
    """`app/__init__.py` 只做包标记；导入任何应用模块都会在包加载期固化依赖。"""
    path = app_dir / "__init__.py"
    if not path.exists():
        return ["Missing app/__init__.py"]
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    roots = {name.split(".", 1)[0] for name in set(trees) | set(packages)}
    errors = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        targets = imported_modules(node, "app", set(packages) | {"app"})
        if isinstance(node, ast.ImportFrom):
            # `from x import y` 的基名 `x` 只是命名空间；真正导入的是 `x.y`。
            targets = targets[1:] or targets[:1]
        for target in targets:
            root = target.split(".", 1)[0]
            if target in {"", "app"} or target.startswith("app.") or root in roots:
                errors.append(
                    f"app/__init__.py:{node.lineno} imports app module {target or node.module or '.'}"
                )
    return errors


def _defines_router(tree):
    for node in tree.body:
        if isinstance(node, ast.Assign):
            if any(
                isinstance(target, ast.Name) and target.id == "router"
                for target in node.targets
            ):
                return True
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "router"
        ):
            return True
    return False


def _loop_router_modules(tree, variable):
    modules = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.For):
            continue
        if not any(
            isinstance(name, ast.Name) and name.id == variable
            for name in ast.walk(node.target)
        ):
            continue
        if isinstance(node.iter, (ast.Tuple, ast.List)):
            for item in node.iter.elts:
                if (
                    isinstance(item, ast.Attribute)
                    and item.attr == "router"
                    and isinstance(item.value, ast.Name)
                ):
                    modules.add(item.value.id)
    return modules


def _included_router_modules(main_tree):
    included = set()
    for node in ast.walk(main_tree):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "include_router"
            and node.args
        ):
            continue
        arg = node.args[0]
        if (
            isinstance(arg, ast.Attribute)
            and arg.attr == "router"
            and isinstance(arg.value, ast.Name)
        ):
            included.add(arg.value.id)
        elif isinstance(arg, ast.Name):
            included.update(_loop_router_modules(main_tree, arg.id))
    return included


def check_route_registration(trees):
    """main.py 的 include_router 必须覆盖全部定义 router 的 routes/*.py。"""
    main_tree = trees.get("main")
    if main_tree is None:
        return ["Missing app/main.py"]
    routes = sorted(
        name.split(".", 1)[1] for name in trees if name.startswith("routes.")
    )
    if not routes:
        return ["No route modules found under app/routes"]
    included = _included_router_modules(main_tree)
    errors = []
    for name in routes:
        if not _defines_router(trees[f"routes.{name}"]):
            errors.append(f"Route module has no module-level router: routes.{name}")
        elif name not in included:
            errors.append(
                f"Route module not registered with app.include_router: routes.{name}"
            )
    for name in sorted(included - set(routes)):
        errors.append(f"main.py includes unknown router module: routes.{name}")
    return errors


def check_static_assets(app_dir=APP):
    """静态 JS 与模板不得成为孤儿，模板引用的静态资源必须存在。"""
    static_dir = app_dir / "static"
    templates_dir = app_dir / "templates"
    if not static_dir.is_dir() or not templates_dir.is_dir():
        return ["Missing app/static or app/templates directory"]
    static_files = {path.name for path in static_dir.iterdir() if path.is_file()}
    templates = {
        path.name: path.read_text(encoding="utf-8")
        for path in sorted(templates_dir.glob("*.html"))
    }
    referenced = set()
    for text in templates.values():
        referenced.update(_STATIC_REF.findall(text))
    for path in sorted(static_dir.iterdir()):
        if path.is_file() and path.suffix in {".js", ".css", ".json"}:
            referenced.update(_STATIC_REF.findall(path.read_text(encoding="utf-8")))
    errors = [
        f"Orphan static asset not referenced by a template or script: static/{name}"
        for name in sorted(static_files - referenced)
    ]
    for name, text in templates.items():
        for ref in sorted(set(_STATIC_REF.findall(text)) - static_files):
            errors.append(
                f"Template {name} references missing static asset: static/{ref}"
            )
    sources = "\n".join(
        path.read_text(encoding="utf-8-sig") for path in sorted(app_dir.rglob("*.py"))
    )
    for name in sorted(templates):
        if name not in sources:
            errors.append(f"Orphan template not loaded by app code: templates/{name}")
    return errors


def load_trees(app_dir=APP):
    trees = {}
    packages = set()
    for path in sorted(app_dir.rglob("*.py")):
        parts = list(path.relative_to(app_dir).with_suffix("").parts)
        if parts[-1] == "__init__":
            parts.pop()
            packages.add(".".join(parts))
        if parts:
            trees[".".join(parts)] = ast.parse(
                path.read_text(encoding="utf-8-sig"), filename=str(path)
            )
    return trees, packages


def main():
    trees, packages = load_trees()
    errors = check_modules(trees, packages)
    errors.extend(check_boundary_table(trees, packages))
    errors.extend(check_app_init(trees, packages))
    errors.extend(check_route_registration(trees))
    errors.extend(check_static_assets())
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    routes = sum(1 for name in trees if name.startswith("routes."))
    print(
        f"Module boundaries and eager imports checked: {len(trees)} modules, no cycles. "
        f"Leaf boundaries: {len(LEAF_BOUNDARIES)}; adapter-only rules: {len(ADAPTER_ONLY)}; "
        f"routes registered: {routes}; static assets and templates referenced."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
