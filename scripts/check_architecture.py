"""Check source ownership and import direction without importing the application."""

import ast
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
}


def imported_modules(node, module, packages):
    if isinstance(node, ast.Import):
        return [item.name for item in node.names]
    if isinstance(node, ast.ImportFrom):
        target = node.module or ""
        if node.level:
            package = module if module in packages else module.rpartition(".")[0]
            parts = package.split(".")
            parent = parts[: len(parts) - node.level + 1]
            target = ".".join([*parent, *([target] if target else [])])
        return [target, *(f"{target}.{item.name}" for item in node.names)]
    return []


def module_bindings(tree, trees):
    """本模块内绑定到 app 内其他模块的局部名：`import a.b [as x]` / `from a import b [as x]`。"""
    bindings = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                bindings[item.asname or item.name] = item.name
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            for item in node.names:
                if f"{node.module}.{item.name}" in trees:
                    bindings[item.asname or item.name] = f"{node.module}.{item.name}"
    return bindings


def _is_private(name):
    return name.startswith("_") and not name.startswith("__")


def private_imports(trees):
    """跨模块引用下划线私有名即封装泄漏：`from m import _x` 与 `m._x` 属性访问都算。

    只检查 app 内的模块级导入与模块属性。测试替身和实例私有属性不在扫描范围内。
    """
    errors = []
    for module, tree in trees.items():
        bindings = module_bindings(tree, trees)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and not node.level:
                base = node.module or ""
                for item in node.names:
                    if _is_private(item.name) and base in trees:
                        errors.append(f"{module}:{node.lineno} imports private {base}.{item.name}")
            elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                target = bindings.get(node.value.id)
                if target and target != module and _is_private(node.attr):
                    errors.append(f"{module}:{node.lineno} accesses private {target}.{node.attr}")
    return errors


def eager_imports(tree, module, packages):
    """Imports executed while loading a module; function bodies are lazy.

    `if TYPE_CHECKING:` 块在运行期恒为假，其中的 import 不构成加载期
    依赖——类型注解解环的标准手段（QUA-P2-5 注解引入），不计入环检测。
    """
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Name)
            and node.test.id == "TYPE_CHECKING"
        ):
            continue
        yield from imported_modules(node, module, packages)
        yield from eager_imports(node, module, packages)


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


def check_modules(trees, packages=frozenset()):
    errors = [f"Missing owned module: {module}" for module in sorted(LEAF_BOUNDARIES.keys() - trees.keys())]
    errors.extend(private_imports(trees))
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


def main():
    trees = {}
    packages = set()
    for path in sorted(APP.rglob("*.py")):
        parts = list(path.relative_to(APP).with_suffix("").parts)
        if parts[-1] == "__init__":
            parts.pop()
            packages.add(".".join(parts))
        if parts:
            trees[".".join(parts)] = ast.parse(
                path.read_text(encoding="utf-8-sig"), filename=str(path)
            )
    errors = check_modules(trees, packages)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(
        f"Module boundaries and eager imports checked: {len(trees)} modules, no cycles."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
