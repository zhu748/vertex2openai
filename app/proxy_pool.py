"""Shared proxy nodes and durable per-credential routing decisions.

All mutations run inside the host's state transaction. Reads and dispatch never
sample a proxy. Random sampling runs only when creating a random binding,
building a deletion plan, or migrating a manually fixed binding whose node
failed at runtime and was auto-disabled in the pool.
"""
import copy
import hashlib
import json
import secrets
import time
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import config
from logger import log
from proxies.protocols import ProxyResolveError, mask_proxy_uri, validate_proxy_uri
from proxy_config import parse_proxy_list
from proxy_import import proxy_identity


class PoolConflict(ValueError):
    pass


def account_ref(record):
    if record.get("key"):
        ref = record.get("proxy_ref")
        if isinstance(ref, str) and ref.startswith("key:") and len(ref) <= 128:
            return ref
        # Old rows have no reference. Derive the same one on every read until
        # the next credential save persists it, including on a key rotation.
        return "key:" + hashlib.sha256(record["key"].encode()).hexdigest()[:24]
    return "cookie:" + str(record.get("id") or "")


def binding_for(state, record):
    bindings = state.get("proxy_bindings")
    return bindings.get(account_ref(record)) if bindings else None


def available(host, record):
    state = getattr(host, "committed_state", {})
    binding = binding_for(state, record)
    nodes = state.get("proxy_pool", {})
    if binding and binding["mode"] in ("fixed", "random"):
        return bool(nodes.get(binding["node"], {}).get("enabled"))
    if binding and binding["mode"] == "direct":
        return True
    order = state.get("proxy_order", [])
    return not order or any(key == "direct" or nodes[key]["enabled"] for key in order)


def _node_entry(node_id, node):
    return {"uri": node["uri"], "node_id": node_id, "version": node["version"]}


def pool_entries(state):
    """Enabled pool entries with node identity. An empty pool allows direct access."""
    nodes = state["proxy_pool"]
    order = state["proxy_order"]
    entries = [
        {"uri": "direct", "node_id": "direct", "version": ""}
        if key == "direct"
        else _node_entry(key, nodes[key])
        for key in order
        if key == "direct" or nodes[key]["enabled"]
    ]
    if order and not entries:
        raise ProxyResolveError(
            "代理池没有启用的节点，请在代理管理中启用节点。", retry_new_port=False, node_failure=False
        )
    return entries


def pool_urls(state):
    """An empty pool allows direct access. A disabled pool does not."""
    return [entry["uri"] for entry in pool_entries(state)]


def route_snapshot(state, record=None):
    """Resolve one immutable committed snapshot into (entries, binding_info)."""
    binding = binding_for(state, record) if record else None
    ref = account_ref(record) if record else ""
    if not binding or binding["mode"] in ("pool", "global"):
        entries = pool_entries(state) or [{"uri": "direct", "node_id": "direct", "version": ""}]
        return entries, ({"ref": ref, "mode": "pool", "node": ""} if record else None)
    if binding["mode"] == "direct":
        return [{"uri": "direct", "node_id": "direct", "version": ""}], {"ref": ref, "mode": "direct", "node": ""}
    node = state["proxy_pool"].get(binding["node"])
    if not node or not node["enabled"]:
        raise ProxyResolveError(
            "账号固定代理已停用或等待分配，请先检查代理管理。", retry_new_port=False, node_failure=False
        )
    return [_node_entry(binding["node"], node)], {"ref": ref, "mode": binding["mode"], "node": binding["node"]}


def route(state, record=None):
    """Resolve one immutable committed snapshot, including its node order."""
    entries, _ = route_snapshot(state, record)
    return [entry["uri"] for entry in entries]


def _candidates(nodes, exclude=""):
    return [key for key, node in nodes.items() if node["enabled"] and key != exclude]


def _choose(nodes, current, mode, node_id=""):
    if mode in ("pool", "global"):
        return None
    if mode == "direct":
        return {"mode": mode, "node": ""}
    if mode == "fixed" and nodes.get(node_id, {}).get("enabled"):
        return {"mode": mode, "node": node_id}
    if mode == "random":
        if current and current["mode"] == "random" and nodes.get(current["node"], {}).get("enabled"):
            return current
        choices = _candidates(nodes)
        if choices:
            return {"mode": mode, "node": secrets.choice(choices)}
    raise ValueError("没有可分配的启用节点，请先添加或启用代理。")


def reconcile_accounts(state, old, records, submitted, *, express=False):
    """Called on list replacement, never on token refresh. Publish only after validation."""
    bindings = dict(state.get("proxy_bindings", {}))
    nodes = state.get("proxy_pool", {})
    # Stage additions until every credential has passed validation.
    index = None
    previous = {account_ref(row) for row in old}
    by_key = {row["key"]: account_ref(row) for row in old} if express else {}
    field = "key" if express else "cookie"
    inputs = {str(item.get(field, "")).strip(): item for item in submitted if isinstance(item, dict)}
    kept = set()
    for row in records:
        item = inputs.get(row[field], {})
        if express:
            requested = item.get("proxy_ref")
            known = by_key.get(row["key"])
            if requested and (not isinstance(requested, str) or requested not in previous
                              or (known and known != requested)):
                raise PoolConflict("密钥标识已变化，请刷新凭证列表。")
            row["proxy_ref"] = known or requested or "key:" + uuid4().hex
        ref = account_ref(row)
        if ref in kept:
            raise PoolConflict("不可重复使用同一凭证标识。")
        kept.add(ref)
        mode = item.get("proxy_choice")
        if "proxy_order" in state:
            own = _take_proxies(row)
            if own:
                if ref in previous or mode:
                    raise PoolConflict("请在凭证行选择代理池节点，旧代理配置不能覆盖已有绑定。")
                try:
                    if index is None:
                        index = NodeIndex(dict(nodes), list(state["proxy_order"]))
                    bindings[ref] = index.import_account(own)
                except ValueError as exc:
                    raise PoolConflict(str(exc)) from exc
                continue
        if ref in previous:
            continue
        if mode:
            try:
                selection = _choose(nodes, None, mode, str(item.get("proxy_node", "")))
            except ValueError as exc:
                raise PoolConflict(str(exc)) from exc
            if selection:
                bindings[ref] = selection
    if index:
        state.update(proxy_pool=index.nodes, proxy_order=index.order)
    for ref in previous - kept:
        bindings.pop(ref, None)
    if bindings or "proxy_bindings" in state:
        state["proxy_bindings"] = bindings


def _globals(state):
    settings = state.get("settings") or {}
    stored = settings.get("proxy_urls")
    if stored is None:
        stored = settings.get("proxy_url")
    if stored is None:
        stored = config.PROXY_URLS if config.PROXY_URLS is not None else config.PROXY_URL
    return parse_proxy_list(stored)


def _take_proxies(row):
    row.pop("proxy", None)
    row.pop("proxy_fallback", None)
    return row.pop("proxies", [])


def validate_order(nodes, order):
    ids = set(order)
    if len(order) != len(ids) or ids - {"direct"} != set(nodes) or "direct" in nodes:
        raise ValueError("代理顺序必须包含全部节点，不能重复或遗漏。")


class NodeIndex:
    """Resolve legacy addresses to stable IDs once, preserving the first occurrence."""

    def __init__(self, nodes, order):
        self.nodes = nodes
        self.order = order
        self.ids = {}
        for key, node in nodes.items():
            identity = proxy_identity(_validated(node["uri"]))
            if identity in self.ids or key == "direct":
                raise ValueError("代理池存在重复配置或无效标识。")
            self.ids[identity] = key

    def include(self, uri, name=""):
        if uri == "direct":
            return "direct"
        identity = proxy_identity(_validated(uri))
        if identity not in self.ids:
            if len(self.nodes) >= 512:
                raise ValueError("代理池最多保存 512 条，未写入任何更改。")
            key = self.ids[identity] = uuid4().hex
            label = name.strip() or unquote(urlsplit(uri).fragment)[:80].strip() or "代理 " + key[:6]
            self.nodes[key] = {"uri": uri, "name": label, "enabled": True, "version": uuid4().hex}
        key = self.ids[identity]
        if key not in self.order:
            self.order.append(key)
        return key

    def import_account(self, urls):
        first = [self.include(uri) for uri in urls][0]
        if first == "direct":
            return {"mode": "direct", "node": ""}
        return {"mode": "fixed", "node": first}


def migration_draft(state, repo):
    """Prepare a detached upgrade, including first-run environment imports."""
    draft = copy.deepcopy(state)
    keys = repo._express_records(draft)
    if not keys and not draft.get("express_keys_initialized"):
        keys = repo._clean_express_records(config.ENV_EXPRESS_KEYS)
    cookies = repo._clean_cookie_accounts(
        repo._cookie_records(draft), reject_duplicates=isinstance(draft.get("cookie_accounts"), list)
    )
    nodes = draft.setdefault("proxy_pool", {})
    old_nodes = list(nodes)
    index = NodeIndex(nodes, [])
    for uri in _globals(draft):
        key = index.include(uri)
        if key == "direct" and key not in index.order:
            index.order.append(key)
    original_order = set(index.order)
    index.order.extend(key for key in old_nodes if key not in original_order)
    bindings, seen = {}, set()
    formerly_custom, lost_fallback, paused = [], [], []
    for row in [*keys, *cookies]:
        ref = account_ref(row)
        if ref in seen:
            raise ValueError("凭证标识重复，无法迁移代理绑定。")
        seen.add(ref)
        binding = binding_for(draft, row)
        fallback = row.get("proxy_fallback", True)
        own = _take_proxies(row)
        imported = index.import_account(own) if own else None
        if not binding:
            binding = imported
            if own and own[0] != "direct":
                formerly_custom.append(ref)
                if len(own) > 1 or (fallback and original_order):
                    lost_fallback.append(ref)
        if binding and binding["mode"] not in ("global", "pool"):
            mode, key = binding["mode"], binding["node"]
            if (mode not in ("fixed", "random", "direct") or
                    (mode != "direct" and key not in nodes and not (mode == "random" and not key))):
                raise ValueError("代理绑定引用了不存在的节点，无法自动迁移。")
            bindings[ref] = binding
            if mode != "direct" and not nodes.get(key, {}).get("enabled"):
                paused.append(ref)
    validate_order(nodes, index.order)
    settings = draft.get("settings")
    if isinstance(settings, dict):
        settings.pop("proxy_url", None)
        settings.pop("proxy_urls", None)
    for field in ("proxy_global_refs", "proxy_auto_assign", "google_cookie"):
        draft.pop(field, None)
    draft.update(proxy_schema_version=1, proxy_order=index.order, proxy_bindings=bindings,
                 express_keys=keys, express_keys_initialized=True,
                 cookie_accounts=cookies, cookie_accounts_initialized=True)
    newly_shared = [mask_proxy_uri(nodes[key]["uri"]) for key in index.order
                    if key not in original_order and nodes[key]["enabled"]]
    summary = {"added": len(nodes) - len(old_nodes), "existing": len(old_nodes),
               "fixed": len(formerly_custom), "shared": len(newly_shared),
               "following": len(seen) - len(bindings), "new_shared_nodes": newly_shared,
               "fixed_accounts": formerly_custom, "fallback_removed": lost_fallback,
               "paused": paused, "auto_assign_removed": bool(state.get("proxy_auto_assign"))}
    return draft, summary


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _validated(uri):
    if not uri or uri == "direct" or len(uri) > 16384 or validate_proxy_uri(uri):
        raise ValueError("请输入完整、有效的代理节点，直连不能加入代理池。")
    return uri


def _clear_auto_disabled(node):
    node.pop("auto_disabled", None)
    node.pop("disabled_reason", None)
    node.pop("disabled_at", None)


def _binding_snapshot(state, ref):
    if not ref:
        return None
    cur = state.get("proxy_bindings", {}).get(ref)
    return {"ref": ref, "mode": cur["mode"], "node": cur["node"]} if cur else {"ref": ref, "mode": "pool", "node": ""}


def _next_entries_safe(state, ref):
    if not ref:
        return []
    binding = state.get("proxy_bindings", {}).get(ref)
    if not binding or binding["mode"] in ("pool", "global"):
        try:
            return pool_entries(state)
        except ProxyResolveError:
            return []
    if binding["mode"] == "direct":
        return [{"uri": "direct", "node_id": "direct", "version": ""}]
    node = state.get("proxy_pool", {}).get(binding["node"])
    if not node or not node["enabled"]:
        return []
    return [_node_entry(binding["node"], node)]


class ProxyPool:
    def __init__(self, host):
        self.host = host

    def _records(self, state):
        repo = self.host._credentials
        return {account_ref(r): r for r in [*repo._express_records(state), *repo._cookie_records(state)]}

    @staticmethod
    def _revision(state, records):
        # Leave automatically rotated cookie values out of the comparison.
        return _digest([state.get("proxy_pool"), state.get("proxy_bindings"), state.get("proxy_order"),
                        [(ref, row.get("note"), row["enabled"], row["project_id"],
                          row.get("key")) for ref, row in records.items()]])

    def snapshot(self, state=None):
        state = self.host.committed_state if state is None else state
        records = self._records(state)
        nodes = state.get("proxy_pool", {})
        order = state.get("proxy_order", list(nodes))
        accounts = []
        for ref, row in records.items():
            binding = binding_for(state, row) or {"mode": "pool", "node": ""}
            accounts.append({"ref": ref, "note": row["note"], "enabled": row["enabled"],
                             "mode": binding["mode"], "node": binding["node"]})
        return {"revision": self._revision(state, records), "order": order,
                "nodes": [
                    {
                        "id": key,
                        "name": n["name"],
                        "enabled": n["enabled"],
                        "version": n["version"],
                        "address": mask_proxy_uri(n["uri"]),
                        **({"auto_disabled": True,
                            "disabled_reason": n.get("disabled_reason", ""),
                            "disabled_at": n.get("disabled_at", 0)}
                           if n.get("auto_disabled") and not n["enabled"] else {}),
                    }
                    for key in order if key != "direct" for n in (nodes[key],)
                ],
                "accounts": accounts}

    def test_uri(self, node_id, ref, revision):
        state = self.host.committed_state
        records = self._records(state)
        if revision != self._revision(state, records):
            raise PoolConflict("代理配置已变化，请刷新后重测。")
        if node_id:
            if node_id not in state.get("proxy_pool", {}):
                raise ValueError("代理已删除。")
            return state["proxy_pool"][node_id]["uri"]
        if ref not in records:
            raise ValueError("凭证已删除。")
        return route(state, records[ref])[0]

    def disable_failed(self, node_id, expected_version, *, ref="", expected_binding=None, reason=""):
        """Auto-disable a runtime-unavailable node and migrate bindings bound to it.

        - fixed -> node_id  becomes random -> random enabled node (or "" if none left)
        - random -> node_id becomes pool (removed from proxy_bindings, follows proxy_order)
        """
        unchanged = {"changed": False, "disabled": False, "transitions": [], "next_entries": []}
        if not node_id or node_id == "direct":
            return unchanged
        sanitized_reason = str(reason or "unavailable")[:120]
        saved = []
        with self.host.write_transaction(on_saved=saved.append) as commit:
            current = self.host.live_state
            if "proxy_order" not in current:
                return unchanged
            nodes_now = current.get("proxy_pool", {})
            node_now = nodes_now.get(node_id)
            if not node_now:
                return unchanged
            if not node_now.get("enabled"):
                if (
                    node_now.get("auto_disabled")
                    and ref
                    and expected_binding
                    and expected_binding.get("node") == node_id
                ):
                    cur_binding = current.get("proxy_bindings", {}).get(ref)
                    old_mode = expected_binding.get("mode")
                    migrated_fixed = (
                        old_mode == "fixed"
                        and (not cur_binding or (cur_binding["mode"] == "random" and cur_binding["node"] != node_id))
                    )
                    migrated_random = old_mode == "random" and not cur_binding
                    if migrated_fixed or migrated_random:
                        return {
                            "changed": False,
                            "disabled": False,
                            "transitions": [],
                            "next_entries": _next_entries_safe(current, ref),
                            "next_binding": _binding_snapshot(current, ref),
                        }
                return unchanged
            if not expected_version or node_now.get("version") != expected_version:
                return unchanged
            draft = dict(current)
            nodes = draft["proxy_pool"] = copy.deepcopy(nodes_now)
            bindings = draft["proxy_bindings"] = dict(current.get("proxy_bindings", {}))
            node = nodes[node_id]
            node.update(
                enabled=False,
                version=uuid4().hex,
                auto_disabled=True,
                disabled_reason=sanitized_reason,
                disabled_at=int(time.time()),
            )
            choices = _candidates(nodes, node_id)
            transitions = []
            for acct_ref, binding in list(bindings.items()):
                if binding.get("node") != node_id:
                    continue
                if binding["mode"] == "fixed":
                    chosen = secrets.choice(choices) if choices else ""
                    bindings[acct_ref] = {"mode": "random", "node": chosen}
                    transitions.append((acct_ref, "fixed", "random", chosen))
                elif binding["mode"] == "random":
                    bindings.pop(acct_ref, None)
                    transitions.append((acct_ref, "random", "pool", ""))
            masked = mask_proxy_uri(node["uri"])
            current.update(draft)
            commit()
        persisted = saved[0] if saved else draft
        migrated_ref = bool(ref) and any(acct_ref == ref for acct_ref, _, _, _ in transitions)
        next_entries = _next_entries_safe(persisted, ref) if migrated_ref else []
        next_binding = _binding_snapshot(persisted, ref) if migrated_ref else None
        fixed_count = sum(1 for _, old, _, _ in transitions if old == "fixed")
        random_count = sum(1 for _, old, _, _ in transitions if old == "random")
        extra = []
        if fixed_count:
            suffix = "" if choices else "（无可用节点，已暂停等待分配）"
            extra.append(f"{fixed_count} 个固定绑定凭证切为随机分配{suffix}")
        if random_count:
            extra.append(f"{random_count} 个随机绑定凭证切为跟随代理池顺序")
        detail = f"；{'，'.join(extra)}" if extra else ""
        log.warn(f"[代理池] 运行时检测到代理 {masked} 不可用（{sanitized_reason}），已自动停用{detail}。")
        return {
            "changed": True,
            "disabled": True,
            "transitions": transitions,
            "next_entries": next_entries,
            "next_binding": next_binding,
        }

    def change(self, op, body, node_id=""):
        saved = []
        with self.host.write_transaction(on_saved=saved.append) as commit:
            current = self.host.live_state
            records = self._records(current)
            if body.revision != self._revision(current, records):
                raise PoolConflict("另一窗口已更新代理或账号，请核对后重试。")
            # Validate a detached draft before touching live state. An exception
            # before commit must not be persisted by an unrelated later write.
            draft = dict(current)
            nodes = draft["proxy_pool"] = copy.deepcopy(current.get("proxy_pool", {}))
            bindings = draft["proxy_bindings"] = dict(current.get("proxy_bindings", {}))
            order = draft["proxy_order"] = list(current.get("proxy_order", nodes))
            if op == "add":
                uris = parse_proxy_list(body.text, default_scheme=body.scheme)
                if not uris or len(uris) > 200 or (len(uris) > 1 and body.name):
                    raise ValueError("每次导入 1–200 条，批量添加请使用链接自带的备注。")
                index = NodeIndex(nodes, order)
                before = len(nodes)
                for uri in uris:
                    index.include(_validated(uri), body.name)
                if len(nodes) == before:
                    raise ValueError("所有节点均已存在，未重复添加。")
            elif op == "edit":
                if node_id not in nodes:
                    raise ValueError("节点不存在。")
                node = nodes[node_id]
                if body.name is not None:
                    if not body.name.strip():
                        raise ValueError("请填写名称。")
                    node["name"] = body.name.strip()
                if body.enabled is not None and node["enabled"] != body.enabled:
                    node.update(enabled=body.enabled, version=uuid4().hex)
                    _clear_auto_disabled(node)
                if body.text:
                    uris = parse_proxy_list(body.text)
                    if len(uris) != 1:
                        raise ValueError("编辑时只能填写一个节点。")
                    uri = _validated(uris[0])
                    if any(proxy_identity(n["uri"]) == proxy_identity(uri)
                           for key, n in nodes.items() if key != node_id):
                        raise ValueError("此代理已存在。")
                    node.update(uri=uri, version=uuid4().hex)
                    _clear_auto_disabled(node)
            elif op == "settings":
                validate_order(nodes, body.order)
                draft["proxy_order"] = list(body.order)
            elif op == "bind":
                if not body.refs:
                    raise ValueError("请选择要绑定的账号。")
                for ref in body.refs:
                    if ref not in records:
                        raise ValueError("凭证不存在。")
                    selected = _choose(nodes, bindings.get(ref), body.mode, body.node)
                    if selected:
                        bindings[ref] = selected
                    else:
                        bindings.pop(ref, None)
            elif op in ("preview", "apply"):
                removing = body.delete_id
                if removing:
                    if removing not in nodes:
                        raise ValueError("代理已删除。")
                    targets = [ref for ref, b in bindings.items() if b["node"] == removing]
                    if any(bindings[ref]["mode"] != "random" for ref in targets):
                        raise ValueError("请先换绑手动固定的账号，再删除节点。")
                else:
                    targets = []
                    for ref in dict.fromkeys(body.refs):
                        if ref not in records:
                            raise ValueError("凭证不存在。")
                        b = bindings.get(ref)
                        if not b or (b["mode"] == "random" and not b["node"]):
                            targets.append(ref)
                    if not targets:
                        raise ValueError("没有需要分配的账号，已有固定绑定已保留。")
                choices = _candidates(nodes, removing)
                if not choices and not removing:
                    raise ValueError("代理池中没有启用的节点。")
                if op == "preview":
                    return {"revision": body.revision, "plan": {
                        ref: secrets.choice(choices) if choices else "" for ref in targets},
                        "empties_pool": bool(removing and len(nodes) == 1)}
                if set(targets) != set(body.plan) or any(key not in (choices or [""]) for key in body.plan.values()):
                    raise PoolConflict("预览与当前绑定不一致，请重新预览。")
                if removing:
                    del nodes[removing]
                    order.remove(removing)
                for ref, key in body.plan.items():
                    bindings[ref] = {"mode": "random", "node": key}
            else:
                raise ValueError("未知操作。")
            expected = self._revision(draft, records)
            current.update(draft)
            commit()
        result = self.snapshot(saved[0])
        if result["revision"] != expected:
            raise PoolConflict("配置已重新加载，请检查最新绑定。")
        return result
