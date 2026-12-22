"""Shared proxy nodes and durable per-credential routing decisions.

All mutations run inside the host's state transaction. Reads and dispatch never
sample a proxy. Only creation of a random binding or a deletion plan may do so.
"""
import copy
import hashlib
import json
import secrets
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import config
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
    if not binding or binding["mode"] not in ("fixed", "random"):
        return True
    return bool(state.get("proxy_pool", {}).get(binding["node"], {}).get("enabled"))


def route(state, record):
    """Return None for the original account chain, [] for global inheritance."""
    binding = binding_for(state, record)
    if not binding:
        return None
    if binding["mode"] == "global":
        return []
    if binding["mode"] == "direct":
        return ["direct"]
    node = state.get("proxy_pool", {}).get(binding["node"])
    if not node or not node["enabled"]:
        raise ProxyResolveError("账号固定代理已停用或等待分配，请先检查代理管理。", retry_new_port=False)
    return [node["uri"]]


def _candidates(nodes, exclude=""):
    return [key for key, node in nodes.items() if node["enabled"] and key != exclude]


def _choose(nodes, current, mode, node_id=""):
    if mode == "custom":
        return None
    if mode in ("global", "direct"):
        return {"mode": mode, "node": ""}
    if mode == "fixed" and nodes.get(node_id, {}).get("enabled"):
        return {"mode": mode, "node": node_id}
    if mode == "random":
        if current and current["mode"] == "random" and current["node"]:
            return current
        choices = _candidates(nodes)
        if choices:
            return {"mode": mode, "node": secrets.choice(choices)}
    raise ValueError("没有可分配的启用节点，请先添加或启用代理。")


def reconcile_accounts(state, old, records, submitted, *, express=False):
    """Called on list replacement, never on token refresh. Publish only after validation."""
    bindings = dict(state.get("proxy_bindings", {}))
    nodes = state.get("proxy_pool", {})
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
        if ref in previous:
            continue
        mode = item.get("proxy_choice")
        if not mode and not row["proxies"] and state.get("proxy_auto_assign"):
            mode = "random"
        if mode:
            try:
                selection = _choose(nodes, None, mode, str(item.get("proxy_node", "")))
            except ValueError as exc:
                raise PoolConflict(str(exc)) from exc
            if selection:
                bindings[ref] = selection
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


def reconcile_order(state, urls):
    """A legacy list edit retains explicit pool links only for unchanged entries."""
    if "proxy_global_refs" in state:
        old = dict(zip(_globals(state), state["proxy_global_refs"], strict=False))
        state["proxy_global_refs"] = [old.get(uri, "") for uri in urls]


def _order(state):
    refs = state.get("proxy_global_refs", [])
    nodes = state.get("proxy_pool", {})
    result = {}
    for index, uri in enumerate(_globals(state)):
        ref = refs[index] if index < len(refs) else ""
        if not ref or nodes.get(ref, {}).get("uri") != uri:
            ref = f"legacy:{index}"
        result[ref] = uri
    return result


def _set_order(state, order, legacy):
    if len(order) > 32 or len(order) != len(set(order)):
        raise ValueError("全局列表最多 32 条，不能包含重复项。")
    urls, refs = [], []
    for key in order:
        node = state.get("proxy_pool", {}).get(key)
        if node and node["enabled"]:
            urls.append(node["uri"])
            refs.append(key)
        elif key.startswith("legacy:") and key in legacy:
            urls.append(legacy[key])
            refs.append("")
        else:
            raise ValueError("全局列表含停用或不存在的节点。")
    if len(set(urls)) != len(urls):
        raise ValueError("此地址已在全局列表中，请先移除重复项。")
    state["settings"] = dict(state.get("settings", {}), proxy_urls=urls, proxy_url=urls[0] if urls else "")
    state["proxy_global_refs"] = refs


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _validated(uri):
    if not uri or uri == "direct" or len(uri) > 16384 or validate_proxy_uri(uri):
        raise ValueError("请输入完整、有效的代理节点，直连不能加入代理池。")
    return uri


def _add(nodes, uris, name):
    if not uris or len(uris) > 200 or (len(uris) > 1 and name):
        raise ValueError("每次导入 1–200 条，批量添加请使用链接自带的备注。")
    identities = {proxy_identity(n["uri"]) for n in nodes.values()}
    added = 0
    for uri in uris:
        identity = proxy_identity(_validated(uri))
        if identity in identities:
            continue
        identities.add(identity)
        if len(nodes) >= 512:
            raise ValueError("代理池最多保存 512 条。")
        node_id = uuid4().hex
        label = name.strip() or unquote(urlsplit(uri).fragment)[:80].strip() or "代理 " + node_id[:6]
        nodes[node_id] = {"uri": uri, "name": label, "enabled": True, "version": uuid4().hex}
        added += 1
    if not added:
        raise ValueError("所有节点均已存在，未重复添加。")
    return added


class ProxyPool:
    def __init__(self, host):
        self.host = host

    def _records(self, state):
        repo = self.host._credentials
        return {account_ref(r): r for r in [*repo._express_records(state), *repo._cookie_records(state)]}

    @staticmethod
    def _revision(state, records):
        # Leave automatically rotated cookie values out of the comparison.
        return _digest([state.get("proxy_pool"), state.get("proxy_bindings"),
                        state.get("proxy_auto_assign"), list(_order(state).items()),
                        [(ref, row.get("note"), row["enabled"], row["proxies"], row["project_id"],
                          row.get("key")) for ref, row in records.items()]])

    def snapshot(self, state=None):
        state = self.host.committed_state if state is None else state
        records = self._records(state)
        nodes = state.get("proxy_pool", {})
        accounts = []
        for ref, row in records.items():
            own = row["proxies"]
            mode = "direct" if own == ["direct"] else "custom" if own else "global"
            binding = binding_for(state, row)
            accounts.append({"ref": ref, "note": row["note"], "enabled": row["enabled"],
                             "mode": binding["mode"] if binding else mode,
                             "node": binding["node"] if binding else "",
                             "custom": [mask_proxy_uri(uri) for uri in own],
                             "linked": bool(binding)})
        return {"revision": self._revision(state, records), "global_version": _digest(list(_order(state).items())),
                "nodes": [{"id": key, "name": n["name"], "enabled": n["enabled"],
                           "version": n["version"], "address": mask_proxy_uri(n["uri"])}
                          for key, n in nodes.items()],
                "accounts": accounts,
                "global": [{"id": key, "address": mask_proxy_uri(uri)}
                           for key, uri in _order(state).items()],
                "auto_assign": bool(state.get("proxy_auto_assign"))}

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
        row = records[ref]
        selected = route(state, row)
        if selected is None:
            selected = row["proxies"]
        return (selected or _globals(state) or ["direct"])[0]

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
            order = _order(current)
            if op == "add":
                if body.source:
                    if body.source == "global":
                        uris = list(order.values())
                    elif body.source in records:
                        uris = records[body.source]["proxies"]
                    else:
                        raise ValueError("来源账号不存在。")
                    uris = [u for u in uris if u != "direct"]
                else:
                    uris = parse_proxy_list(body.text, default_scheme=body.scheme)
                _add(nodes, uris, body.name)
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
                if body.text:
                    uris = parse_proxy_list(body.text)
                    if len(uris) != 1:
                        raise ValueError("编辑时只能填写一个节点。")
                    uri = _validated(uris[0])
                    if any(proxy_identity(n["uri"]) == proxy_identity(uri)
                           for key, n in nodes.items() if key != node_id):
                        raise ValueError("此代理已存在。")
                    node.update(uri=uri, version=uuid4().hex)
                if node_id in order:
                    _set_order(draft, list(order), order)
            elif op == "settings":
                if body.auto_assign is not None:
                    draft["proxy_auto_assign"] = body.auto_assign
                if body.order is not None:
                    _set_order(draft, body.order, order)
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
                        if (not b and not records[ref]["proxies"]) or (b and (
                                b["mode"] == "global" or (b["mode"] == "random" and not b["node"]))):
                            targets.append(ref)
                    if not targets:
                        raise ValueError("没有需要分配的账号，已有固定绑定已保留。")
                choices = _candidates(nodes, removing)
                if not choices and not removing:
                    raise ValueError("代理池中没有启用的节点。")
                if op == "preview":
                    return {"revision": body.revision, "plan": {
                        ref: secrets.choice(choices) if choices else "" for ref in targets},
                        "global_removed": removing in order,
                        "global_copy": bool(removing and removing not in order and
                                            nodes[removing]["uri"] in order.values()),
                        "copies": [ref for ref, row in records.items() if removing and
                                   nodes[removing]["uri"] in row["proxies"]]}
                if set(targets) != set(body.plan) or any(key not in (choices or [""]) for key in body.plan.values()):
                    raise PoolConflict("预览与当前绑定不一致，请重新预览。")
                if removing:
                    del nodes[removing]
                    if removing in order:
                        _set_order(draft, [key for key in order if key != removing], order)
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
