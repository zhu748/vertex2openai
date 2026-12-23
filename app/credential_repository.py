"""Normalize, update and version the persisted Express and Cookie credentials."""

import hashlib
import json
import math
import time
from functools import lru_cache
from typing import TYPE_CHECKING

import config as app_config
from logger import log
from proxy_config import parse_proxy_list
from proxy_pool import account_ref, available, reconcile_accounts

if TYPE_CHECKING:
    from runtime_state import AppState


class CredentialRevisionConflictError(ValueError):
    """A console editor is attempting to overwrite a newer snapshot."""


class CookieAccountConflictError(ValueError):
    """A Cookie edit cannot safely identify unique saved accounts."""


# Cookie 账号去 ID 的 sha256 结果缓存（2026-11 O-9）：无 id 记录每次
# get_cookie_accounts（每请求路径）都做一次全长 sha256（50-200µs，账号
# 多时线性叠加）；以 cookie 串为键做小 LRU，哈希一次终身复用。
@lru_cache(maxsize=256)
def _cookie_record_id(cookie: str) -> str:
    return "cookie-" + hashlib.sha256(cookie.encode()).hexdigest()[:24]


class CredentialsRepository:
    """Manage credential records through the shared durable state transaction.

    The host owns the lock and committed snapshot. Read its current state for
    every operation because reloading replaces the stored dictionaries.
    """

    def __init__(self, host: "AppState"):
        self._host = host

    # ---------- Express API Key（多账号，可热编辑） ----------

    @staticmethod
    def _account_proxy_fields(item) -> dict:
        if not any(k in item for k in ("proxy", "proxies", "proxy_fallback")):
            return {}
        proxies = parse_proxy_list(item.get("proxies") if "proxies" in item else item.get("proxy", ""))
        return {"proxies": proxies, "proxy": proxies[0] if proxies else "",
                "proxy_fallback": bool(item.get("proxy_fallback", True))}


    @staticmethod
    def _normalize_express_record(item) -> dict:
        if isinstance(item, str):
            item = {"key": item}
        if not isinstance(item, dict):
            return {}
        key = str(item.get("key", "") or "").strip()
        if not key:
            return {}
        source = str(item.get("project_source", "") or "").strip().lower()
        if source not in ("auto", "manual"):
            source = ""
        detected = item.get("detected_at", 0)
        if (isinstance(detected, bool) or not isinstance(detected, (int, float))
                or detected < 0 or (isinstance(detected, float) and not math.isfinite(detected))):
            detected = 0
        return {
            "key": key,
            "proxy_ref": account_ref({"key": key, "proxy_ref": item.get("proxy_ref")}),
            "project_id": str(item.get("project_id", "") or "").strip(),
            "project_source": source,
            "detected_at": detected,
            "note": str(item.get("note", "") or "").strip(),
            "enabled": bool(item.get("enabled", True)),
            # Legacy input only. Pool migration and new saves consume these fields.
            **CredentialsRepository._account_proxy_fields(item),
        }


    def _express_records(self, state: dict) -> list:
        stored = state.get("express_keys")
        if not isinstance(stored, list):
            return []
        return [rec for item in stored if (rec := self._normalize_express_record(item))]

    def get_express_keys(self) -> list:
        with self._host.state_lock:
            return self._express_records(self._host.committed_state)

    def cookie_records(self, state: dict) -> list:
        return [rec for item in self._cookie_items(state) if (rec := self._normalize_cookie_record(item))]

    def proxy_accounts(self, state: dict) -> dict:
        """Build the proxy editor's index from the supplied draft or committed state."""
        return {account_ref(r): r for r in [*self._express_records(state), *self.cookie_records(state)]}

    def migration_accounts(self, state: dict) -> tuple[list, list]:
        """Normalize detached records, importing first-run defaults only during migration."""
        keys = self._express_records(state)
        if not keys and not state.get("express_keys_initialized"):
            keys = self._clean_express_records(app_config.ENV_EXPRESS_KEYS)
        cookies = self._clean_cookie_accounts(
            self.cookie_records(state), reject_duplicates=isinstance(state.get("cookie_accounts"), list)
        )
        return keys, cookies

    def _snapshot_from(self, state: dict, kind: str) -> tuple[list, str]:
        records = self._express_records(state) if kind == "keys" else self.cookie_records(state)
        revision_data = records
        if kind == "cookies":
            # Automatic rotation leaves metadata drafts valid; a manual edit increments the epoch.
            revision_data = [state.get("cookie_accounts_revision", 0),
                             [{k: v for k, v in rec.items() if k != "cookie"} for rec in records]]
        revision = hashlib.sha256(json.dumps(revision_data, sort_keys=True, ensure_ascii=False,
                                             separators=(",", ":")).encode()).hexdigest()
        return records, revision

    def credential_snapshot(self, kind: str, *, committed=True) -> tuple[list, str]:
        with self._host.state_lock:
            return self._snapshot_from(self._host.committed_state if committed else self._host.live_state, kind)

    def _check_credential_revision(self, kind: str, expected_revision: str | None) -> None:
        # Called while the mutation lock is held; optional for legacy API clients.
        if expected_revision is not None and self.credential_snapshot(kind, committed=False)[1] != expected_revision:
            raise CredentialRevisionConflictError("服务器凭证列表已更新，当前草稿已保留。请重新加载列表并合并修改后再保存。")


    def set_express_keys(self, records: list, *, expected_revision: str | None = None) -> tuple[list, str]:
        """整表覆盖保存（控制台的增删改都走这里）。

        同时打上 express_keys_initialized 标记：**用户保存空列表后，
        启动时不得再从环境变量把 Key 导回来**（否则删不掉）。
        """
        clean = self._clean_express_records(records)
        saved = []
        with self._host.write_transaction(on_saved=saved.append) as commit:
            self._check_credential_revision("keys", expected_revision)
            state = self._host.live_state
            reconcile_accounts(state, self._express_records(state), clean, records, express=True)
            state["express_keys"] = clean
            self._host.live_state["express_keys_initialized"] = True
            commit()
        log.info(f"🔑 [状态管理器] 已保存 {len(clean)} 个 Express API Key。")
        return self._snapshot_from(saved[0], "keys")


    @staticmethod
    def _clean_express_records(records: list) -> list:
        """批量归一化 Express Key 记录并按 key 去重（保持顺序，空记录丢弃）。"""
        clean, seen = [], set()
        for item in (records or []):
            rec = CredentialsRepository._normalize_express_record(item)
            if rec and rec["key"] not in seen:
                seen.add(rec["key"])
                clean.append(rec)
        return clean


    def update_express_key_project(self, key: str, project_id: str, source: str = "auto", *,
                                   expected: dict | None = None, with_revision: bool = False) -> bool | tuple[list, str]:
        """写回某个 Key 的 Project ID（自动探测或人工覆盖）。"""
        key = (key or "").strip()
        if not key:
            return False
        project_id = (project_id or "").strip()
        source = source if source in ("auto", "manual") else ""
        saved = []
        with self._host.write_transaction(on_saved=saved.append) as commit:
            stored = self._host.live_state.get("express_keys")
            if not isinstance(stored, list):
                return False
            changed = False
            new_list = []
            for item in stored:
                rec = self._normalize_express_record(item)
                if not rec:
                    continue
                if rec["key"] == key:
                    if expected is not None and rec != expected:
                        return False
                    rec["project_id"] = project_id
                    rec["project_source"] = source
                    rec["detected_at"] = time.time()
                    changed = True
                new_list.append(rec)
            if not changed:
                return False
            self._host.live_state["express_keys"] = new_list
            commit()
        # Reload may supersede the whole snapshot. Only the two fields this
        # editor owns determine a conflict; return the winning list/revision.
        receipt = self._snapshot_from(saved[0], "keys") if with_revision else None
        records = receipt[0] if receipt is not None else self._express_records(saved[0])
        current = next((row for row in records if row["key"] == key), None)
        if not current or (current["project_id"], current["project_source"]) != (project_id, source):
            if with_revision:
                raise CredentialRevisionConflictError("Key 的项目配置已更新，请重新加载列表后再保存。")
            return False  # Background probe lost its write; keep its CAS/boolean contract.
        return receipt if receipt is not None else True


    def import_env_express_keys_once(self, env_keys: list) -> int:
        """把环境变量 VERTEX_EXPRESS_API_KEY 做**一次性**初始导入。

        只在从未保存过（没有 express_keys_initialized 标记）时执行，
        因此用户在控制台把 Key 全删光并保存后，重启也不会被环境变量重新灌回来。
        """
        result = 0
        with self._host.write_transaction() as commit:
            if self._host.live_state.get("express_keys_initialized"):
                return 0
            existing = self._host.live_state.get("express_keys")
            if isinstance(existing, list) and existing:
                self._host.live_state["express_keys_initialized"] = True
                result = 0
            else:
                clean = self._clean_express_records(env_keys)
                self._host.live_state["express_keys"] = clean
                self._host.live_state["express_keys_initialized"] = True
                result = len(clean)
                if clean:
                    log.info(f"📥 [状态管理器] 已从环境变量 VERTEX_EXPRESS_API_KEY 一次性导入 {len(clean)} 个 Key，"
                          "此后以控制台保存的列表为准。")
            commit()
        return result


    @staticmethod
    def _normalize_cookie_record(item) -> dict:
        if isinstance(item, str):
            item = {"cookie": item}
        if not isinstance(item, dict):
            return {}
        cookie = str(item.get("cookie", "") or "").strip()
        if not cookie:
            return {}
        record_id = str(item.get("id", "") or "").strip()
        if not record_id:
            record_id = _cookie_record_id(cookie)
        return {"id": record_id, "cookie": cookie,
                "project_id": str(item.get("project_id", "") or "").strip(),
                "note": str(item.get("note", "") or "").strip(),
                "enabled": bool(item.get("enabled", True)),
                **CredentialsRepository._account_proxy_fields(item)}


    @staticmethod
    def _cookie_items(state: dict) -> list:
        stored = state.get("cookie_accounts")
        if isinstance(stored, list):
            return stored
        project = state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or "")
        if "google_cookie" in state:
            return [{"cookie": state["google_cookie"], "project_id": project}]
        return app_config.initial_cookie_accounts(project)

    def get_cookie_accounts(self, *, committed=True) -> list:
        with self._host.state_lock:
            return self.cookie_records(self._host.committed_state if committed else self._host.live_state)

    def _enabled_cookie_by_id(self, state: dict, account_id: str) -> dict | None:
        if account_id:
            for item in self._cookie_items(state):
                # Stored normalized rows have explicit IDs; don't repeatedly parse
                # unrelated proxy lists. Legacy rows derive their ID from the Cookie.
                if isinstance(item, dict) and (saved_id := str(item.get("id") or "").strip()) and saved_id != account_id:
                    continue
                rec = self._normalize_cookie_record(item)
                if rec.get("id") == account_id:
                    return rec if rec["enabled"] else None
        return None

    def get_cookie_dispatch_account(self, account_id: str) -> dict | None:
        """A queued job carries an identity, never authority to send a stale credential."""
        with self._host.state_lock:
            saved = self._enabled_cookie_by_id(self._host.committed_state, account_id)
            if saved and self._host.has_inflight_save and saved != self._enabled_cookie_by_id(self._host.live_state, account_id):
                # An edit of THIS account is pending. Neither its old nor provisional
                # credentials should start new traffic, and we never wait on disk I/O.
                return None
            return saved if saved and available(self._host, saved) else None

    def _clean_cookie_accounts(self, records: list, *, reject_duplicates: bool = False) -> list:
        clean, ids, cookies = [], set(), set()
        for item in records:
            rec = self._normalize_cookie_record(item)
            if not rec:
                continue
            if rec["id"] in ids or rec["cookie"] in cookies:
                # Legacy environment imports still coalesce duplicate entries.
                # Never silently discard a row from an authoritative list save.
                if reject_duplicates:
                    raise CookieAccountConflictError("Cookie 账号 ID 或凭证重复，请检查列表后再保存。")
                continue
            ids.add(rec["id"])
            cookies.add(rec["cookie"])
            clean.append(rec)
        return clean

    def _store_cookie_accounts(self, clean: list, submitted=None) -> None:
        """Replace records and their revision together inside a write transaction."""
        state = self._host.live_state
        reconcile_accounts(state, self.cookie_records(state), clean, submitted or [])
        state["cookie_accounts"] = clean
        epoch = self._host.live_state.get("cookie_accounts_revision", 0)
        self._host.live_state["cookie_accounts_revision"] = (epoch if isinstance(epoch, int) else 0) + 1
        self._host.live_state["cookie_accounts_initialized"] = True
        self._host.live_state.pop("google_cookie", None)

    def set_legacy_cookie(self, cookie: str, project_id: str = "", *, clear: bool = False) -> bool:
        """Edit the first enabled account under the same lock as manual list saves."""
        with self._host.write_transaction() as commit:
            records = self.get_cookie_accounts(committed=False)
            active = next((rec for rec in records if rec["enabled"]), None)
            if clear:
                if active is not None:
                    records.remove(active)
                if active is not None or "cookie_accounts" not in self._host.live_state:
                    self._store_cookie_accounts(records)
                    commit()
                return True
            if active is None:
                if not cookie:
                    return False
                if records:
                    raise CookieAccountConflictError("没有启用的 Cookie 账号，请在账号列表中选择并更新。")
                records.append(self._normalize_cookie_record(
                    {"cookie": cookie, "project_id": project_id or self._host.get_project_id(committed=False)}))
                changed = True
            else:
                changed = False
                if cookie and cookie != active["cookie"]:
                    if any(rec["cookie"] == cookie for rec in records):
                        raise CookieAccountConflictError("该 Cookie 已属于其他账号，请在账号列表中检查。")
                    active["cookie"] = cookie
                    changed = True
                if project_id and project_id != active["project_id"]:
                    active["project_id"] = project_id
                    changed = True
            if changed:
                # Manual token replacement must invalidate old full-list drafts;
                # background rotation uses update_cookie_account_cookie, not this epoch.
                self._store_cookie_accounts(records)
                commit()
            if project_id and project_id != self._host.live_state.get("google_project_id"):
                self._host.live_state["google_project_id"] = project_id
                commit()
            return True

    def set_cookie_accounts(self, records: list, *, preserve_cookie_ids: set[str] | None = None,
                            expected_revision: str | None = None) -> tuple[list, str]:
        # A missing ID is derived from the submitted Cookie. Compare the normalized
        # identities before applying blank-cookie preservation by ID or touching state.
        clean = self._clean_cookie_accounts(records, reject_duplicates=True)
        saved = []
        with self._host.write_transaction(on_saved=saved.append) as commit:
            self._check_credential_revision("cookies", expected_revision)
            if preserve_cookie_ids:
                current = {rec["id"]: rec for rec in self.get_cookie_accounts(committed=False)}
                for rec in clean:
                    if rec["id"] in preserve_cookie_ids:
                        if rec["id"] not in current:
                            raise CookieAccountConflictError("Cookie 账号已被删除，请重新加载列表后再保存。")
                        # Resolve blank-cookie preservation inside the commit
                        # lock, after any rotation or manual replacement.
                        rec["cookie"] = current[rec["id"]]["cookie"]
                if len({rec["cookie"] for rec in clean}) != len(clean):
                    raise CookieAccountConflictError("Cookie 凭证已更新并产生重复，请重新加载列表后再保存。")
            self._store_cookie_accounts(clean, records)
            commit()
        return self._snapshot_from(saved[0], "cookies")


    def import_env_cookie_accounts_once(self) -> int:
        with self._host.write_transaction() as commit:
            if self._host.live_state.get("cookie_accounts_initialized"):
                return 0
            records = self._clean_cookie_accounts(self.get_cookie_accounts(committed=False))
            self._store_cookie_accounts(records)
            commit()
        return len(records)


    def update_cookie_account_cookie(self, account_id: str, new_cookie: str,
                                    *, expected_cookie: str | None = None) -> bool:
        """只更新某个 Cookie 账号的凭证字符串（短期令牌自动续期用）。

        其余字段（project_id/代理/开关/备注）一律不动；其他字段一并改写
        必须走控制台的整表保存接口。锁内完成内存替换，_save 落盘在锁外
        （与既有方法口径一致）；账号不存在或与 expected_cookie 快照不符返回
        False。比较与替换在同一把锁内，迟到的续期不得覆盖手动更换的新凭证。
        """
        new_cookie = str(new_cookie or "").strip()
        if not account_id or not new_cookie:
            return False
        with self._host.write_transaction() as commit:
            records = self._host.live_state.get("cookie_accounts")
            if not isinstance(records, list) or not records:
                return False
            hit = False
            cleaned = []
            for item in records:
                rec = self._normalize_cookie_record(item)
                if not rec:
                    continue
                if rec["id"] == account_id:
                    if expected_cookie is not None and rec["cookie"] != expected_cookie:
                        return False
                    rec["cookie"] = new_cookie
                    hit = True
                cleaned.append(rec)
            if not hit:
                return False
            # A normal token refresh can converge two records, even across
            # projects. Enforce the same whole-Cookie uniqueness as manual saves
            # under this transaction; never delete/merge the other account.
            if any(rec["id"] != account_id and rec["cookie"] == new_cookie for rec in cleaned):
                raise CookieAccountConflictError("新令牌与另一已保存账号的 Cookie 重复；未更改任何账号。")
            self._host.live_state["cookie_accounts"] = cleaned
            self._host.live_state["cookie_accounts_initialized"] = True
            commit()
        return True
