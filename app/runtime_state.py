import copy
import json
import math
import os
import tempfile
import threading
import time
from contextlib import contextmanager

import config as app_config
from config import state_dir as _state_dir_env  # QUA-P2-7：STATE_DIR 单点定义
import state_crypto
from credential_config import mask_cookie
from credential_repository import (
    CookieAccountConflictError as CookieAccountConflictError,
    CredentialRevisionConflictError as CredentialRevisionConflictError,
    CredentialsRepository,
)
from failed_request_bodies import FailedRequestBodies, SETTING as FAILED_BODY_SETTING
from model_settings import (
    ModelOverlay, ModelSettingsBase, ModelSettingsRevision,
    model_override_lookup_keys as model_override_lookup_keys, model_override_receipt,
)
from proxy_config import parse_proxy_list

# S-3：允许把状态落到挂载卷，避免 docker compose 重建后设置与 Cookie 全部丢失。
STATE_DIR = _state_dir_env()  # QUA-P2-7：默认值与解析口径收敛到 config.state_dir
STATE_FILE = os.path.join(STATE_DIR, "web_state.json")
_recovery_lock = threading.Lock()


class StatePersistenceError(RuntimeError):
    """A management update could not be durably committed."""


class SettingsConflictError(ValueError):
    def __init__(self, field):
        self.field = field
        super().__init__(f"{field} 已被另一页面修改，请重新加载后检查草稿再保存。")


def _saved_model_map(state: dict) -> dict:
    settings = state.get("settings")
    overrides = settings.get("model_overrides") if isinstance(settings, dict) else None
    return overrides if isinstance(overrides, dict) else {}


def _same_editor_value(left: object, right: object) -> bool:
    """JSON editor baselines distinguish booleans, not int/float or signed zero."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_editor_value(v, right[k]) for k, v in left.items())
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same_editor_value(a, b) for a, b in zip(left, right, strict=False))
    return isinstance(left, bool) == isinstance(right, bool) and left == right


def _check_expected_settings(current, expected):
    if expected is None:
        return
    for key, snapshot in expected.items():
        present = key in current
        if present != snapshot["present"] or (present and not _same_editor_value(current[key], snapshot.get("value"))):
            raise SettingsConflictError(key)


_MISSING_SETTING = object()


def _same_settings_tree(before, after) -> bool:
    """Exact durable JSON equality for caches and receipts, not editor CAS."""
    if before is after:
        return True
    if type(before) is not type(after):
        return False
    if isinstance(before, dict):
        # JSON object keys are strings; changing their order is not a settings edit.
        return len(before) == len(after) and all(
            _same_settings_tree(v, after.get(k, _MISSING_SETTING)) for k, v in before.items())
    if isinstance(before, (list, tuple)):
        return len(before) == len(after) and all(_same_settings_tree(a, b) for a, b in zip(before, after, strict=False))
    if isinstance(before, float):
        if before == after == 0.0:
            return math.copysign(1.0, before) == math.copysign(1.0, after)
        if math.isnan(before):
            return math.isnan(after)  # unchanged values in legacy files
    return before == after


class AppState:
    """运行态管理器（内存优先 + 写时落盘）。

    P1-4 的改动要点：
      - 旧实现每个 getter 都调 `_load_state()` 同步读盘。全项目有 20+ 处
        get_settings/get_setting/get_effective_settings 调用，且全在 async 请求路径上
        （每压缩一张图片还要再读一次），高并发下会把事件循环串行化。
        现在只在启动和显式 reload() 时读盘。
      - 落盘改为「临时文件 + os.replace」，避免进程崩溃时把 web_state.json 写坏。
      - getter 返回深拷贝，防止调用方无意间改到 model_overrides 这层嵌套字典。
      - 文件权限 0600：里面存着完整的 Google 会话 Cookie。
    """

    def __init__(self):
        self._lock = threading.RLock()
        # 磁盘 IO 专用锁：与状态锁分离，fsync 卡顿不再阻塞事件循环上的读设置。
        self._io_lock = threading.Lock()
        # 写入序号：并发 _save 时防止旧快照覆盖新快照（见 _save）。
        self._save_seq = 0
        self._persisted_seq = 0
        # Only mutators wait for a pending transaction. Runtime and console
        # readers use the published snapshot, never a draft still awaiting I/O.
        self._saved_all = threading.Condition(self._lock)
        self._inflight: set = set()
        self._state = self._read_from_disk() or {}
        self._clean_orphan_temp_files()
        self._committed = copy.deepcopy(self._state)
        self.failed_request_bodies = FailedRequestBodies()
        self._apply_failed_body_setting()
        # Only a durable settings change (or explicit reload) starts a new
        # model cache. Credential-only saves and failed writes keep it warm.
        self._settings_rev = 0
        self._model_settings_revision = ModelSettingsRevision()
        # QUA-P2-6：凭证 CRUD 委托给仓库（存储/持久化仍归本类）。
        self._credentials = CredentialsRepository(self)

    def _apply_failed_body_setting(self) -> None:
        self.failed_request_bodies.set_enabled(
            self._setting_from(self._committed, FAILED_BODY_SETTING) is True)

    def refresh_failed_body_capture(self) -> None:
        with self._lock:
            self._apply_failed_body_setting()

    def _invalidate_effective_cache_locked(self) -> None:
        """设置变更时作废每模型生效设置缓存（调用方需已持 self._lock）。"""
        self._settings_rev += 1
        self._model_settings_revision = ModelSettingsRevision()

    @property
    def _effective_cache(self) -> dict:
        return self._model_settings_revision.cache

    # ---------- 持久化 ----------

    def _read_from_disk(self):
        """读盘并返回字典，不改动当前内存态。

        文件缺失或损坏且已成功备份时返回 None。其他读取错误抛出异常，
        调用方不能把暂时无法读取当作空状态。
        SEC-P2-2：支持可选静态加密——密文信封需 STATE_ENCRYPTION_KEY 才能读；
        有信封而无密钥/密钥错误时拒绝启动（RuntimeError），不进损坏备份路径：
        加密文件本身没坏，降级启动反而会把加密状态覆盖丢失。
        """
        # 启动自检：已设密钥但缺 cryptography 时尽早失败，别等到第一次保存。
        _crypto_error = state_crypto.self_check()
        if _crypto_error is not None:
            print(f"⛔ [状态管理器] {_crypto_error}")
            raise RuntimeError(_crypto_error)
        # Do not infer absence from a stat that can fail (or race with open).
        try:
            try:
                handle = open(STATE_FILE, encoding="utf-8")
            except FileNotFoundError:
                return None
            with handle:
                observed = os.fstat(handle.fileno())
                try:
                    data = json.load(handle)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    data = None
        except OSError as exc:
            raise StatePersistenceError("状态文件暂时无法读取；请检查存储后重试，原文件未改动。") from exc
        if not isinstance(data, dict):
            self._quarantine_malformed_state(observed)
            return None
        if state_crypto.is_encryption_envelope(data):
            try:
                data = state_crypto.decrypt_state_json(data)
            except state_crypto.StateCryptoError as exc:
                # The envelope is not disposable just because we cannot decrypt it.
                raise RuntimeError(str(exc)) from exc
        elif state_crypto.encryption_enabled():
            print("🔐 [状态管理器] 已设置 STATE_ENCRYPTION_KEY：本次保存起 "
                  "web_state.json 将以密文落盘（旧明文文件会在首次保存时被替换）。")
        try:
            os.chmod(STATE_FILE, 0o600)
        except OSError:
            pass
        return data

    @staticmethod
    def _reserve_corrupt_backup() -> str:
        # Protect existing recovery copies, including same-clock saves or a clock
        # rollback. Numbered names also preserve recency for two-copy retention.
        directory = os.path.dirname(STATE_FILE) or "."
        prefix = os.path.basename(STATE_FILE) + ".corrupt-"
        existing = (name[len(prefix):] for name in os.listdir(directory) if name.startswith(prefix))
        stamp = max(time.time_ns(), 1 + max((int(n) for n in existing if n.isascii() and n.isdigit()), default=0))
        while True:
            backup = os.path.join(directory, f"{prefix}{stamp:019d}")
            try:
                fd = os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                stamp += 1
                continue
            os.close(fd)
            return backup

    def _quarantine_malformed_state(self, observed: os.stat_result) -> None:
        with _recovery_lock:
            try:
                current = os.stat(STATE_FILE, follow_symlinks=False)
                if (not os.path.samestat(observed, current) or observed.st_mtime_ns != current.st_mtime_ns
                        or observed.st_size != current.st_size):
                    raise StatePersistenceError("状态文件在读取期间已变化；请重试，未移动或替换当前文件。")
                # The atomic rename preserves the source's mode. Secure it before
                # moving it, or leave it in place instead of creating a public backup.
                os.chmod(STATE_FILE, 0o600)
                backup = self._reserve_corrupt_backup()
                try:
                    os.replace(STATE_FILE, backup)
                except OSError:
                    os.unlink(backup)  # only our exclusive, empty reservation
                    raise
            except OSError as exc:
                raise StatePersistenceError("无法安全备份损坏的状态文件；请检查存储后重试，未覆盖原文件。") from exc
            self._prune_corrupt_backups(backup)
            print(f"⚠️ [状态管理器] 配置文件内容无效，已备份为 {os.path.basename(backup)}，本次使用内存模式。")

    def _prune_corrupt_backups(self, keep: str, limit: int = 2) -> None:
        """只保留最近 limit 份损坏备份：状态卷持续故障时会半写入循环，
        .corrupt-* 每次启动叠加一份且每份都含完整 Cookie，无限累积既是
        磁盘垃圾也是数据残留面（2026-10 补齐）。"""
        target_dir = os.path.dirname(STATE_FILE) or "."
        prefix = os.path.basename(STATE_FILE) + ".corrupt-"
        try:
            backups = sorted(
                (name for name in os.listdir(target_dir)
                 if name.startswith(prefix) and name != os.path.basename(keep)),
                reverse=True)  # 名含时间戳，字典序即时间序
            for name in backups[limit - 1:]:
                try:
                    os.unlink(os.path.join(target_dir, name))
                except OSError:
                    pass
        except OSError:
            pass

    def _clean_orphan_temp_files(self) -> None:
        """清理崩溃残留的临时文件：进程在 mkstemp 与 replace 之间被 kill 时
        .web_state-*.tmp 会永久滞留状态目录（含完整 Cookie），多次崩溃后
        累积成数据残留面（2026-10 补齐）。"""
        target_dir = os.path.dirname(STATE_FILE) or "."
        try:
            for name in os.listdir(target_dir):
                if name.startswith(".web_state-") and name.endswith(".tmp"):
                    try:
                        os.unlink(os.path.join(target_dir, name))
                    except OSError:
                        pass
        except OSError:
            pass

    @contextmanager
    def _write_transaction(self, *, on_saved=None):
        """Reserve the snapshot under the mutation lock; waiters never inherit a failed edit."""
        dirty = False

        def commit() -> None:
            nonlocal dirty
            dirty = True

        with self._saved_all:
            self._saved_all.wait_for(lambda: not self._inflight)
            yield commit
            if not dirty:
                return
            snapshot = copy.deepcopy(self._state)
            self._save_seq += 1
            seq = self._save_seq
            self._inflight.add(seq)
        try:
            superseding = self._save(seq, snapshot)
            if on_saved is not None:
                # A reload may have won before this snapshot reached the I/O lock.
                # Both snapshots are detached from mutable in-memory drafts.
                on_saved(snapshot if superseding is None else superseding)
        finally:
            # Also release on an early exception or a test-injected persistence backend.
            self._finish_write(seq)

    def _finish_write(self, seq: int) -> None:
        with self._saved_all:
            if seq in self._inflight:
                self._inflight.remove(seq)
                self._saved_all.notify_all()

    def _save(self, seq=None, snapshot=None) -> dict | None:
        """Publish success or roll back before admitting the next writer; reads never wait on I/O."""
        if seq is None:
            # Explicit flush (legacy callers); ordinary mutators already reserved a snapshot.
            with self._write_transaction() as commit:
                commit()
            return
        with self._io_lock:
            try:
                if seq <= self._persisted_seq:
                    # A newer reload supersedes this pending snapshot.
                    return self._committed
                # Only holders of the I/O lock replace _committed. Compare
                # before writing, outside the reader lock: a comparison
                # failure must not leave a durable but unpublished snapshot.
                settings_changed = not _same_settings_tree(
                    self._committed.get("settings"), snapshot.get("settings"))
                self._write_snapshot(snapshot)
                with self._lock:
                    if settings_changed:
                        self._invalidate_effective_cache_locked()
                    self._persisted_seq = seq
                    self._committed = snapshot
                    self._apply_failed_body_setting()
            except Exception as exc:
                with self._lock:
                    self._state = copy.deepcopy(self._committed)
                print(f"⚠️ [状态管理器] 无法保存状态到磁盘: {exc}")
                raise StatePersistenceError(
                    "配置保存失败，请检查状态目录权限和磁盘空间；本次更新已回滚。") from exc
            finally:
                # Once the commit/rollback is visible other mutators can proceed, even
                # when this caller is delayed on the way out of the I/O section.
                self._finish_write(seq)

    @staticmethod
    def _write_snapshot(snapshot: dict) -> None:
        target_dir = os.path.dirname(STATE_FILE) or "."
        os.makedirs(target_dir, exist_ok=True)
        # SEC-P2-2：已设 STATE_ENCRYPTION_KEY 时密文落盘；
        # 加密失败（依赖缺失等）走既有回滚路径，内存不会与磁盘分叉。
        disk_payload = state_crypto.encrypt_state_json(snapshot)
        fd, tmp_path = tempfile.mkstemp(prefix=".web_state-", suffix=".tmp", dir=target_dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(disk_payload, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, STATE_FILE)
            # fsync 目录条目：POSIX 下 rename 只保证运行时原子，
            # 断电时目录项可能未持久化——重启后会退回旧版本且无
            # 感知；对目录 fsync 一次补齐崩溃一致性（失败不致命）。
            try:
                dir_fd = os.open(target_dir, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
        try:
            os.chmod(STATE_FILE, 0o600)   # 里面有完整 Google Cookie
        except OSError:
            pass

    def reload(self) -> None:
        """显式从磁盘重载（外部改了文件时用）。"""
        with self._io_lock:
            loaded = self._read_from_disk()
            with self._lock:
                # Both future drafts and committed reads must start from the
                # same disk result. Missing/quarantined state starts empty;
                # leaving the old draft here would re-save a superseded edit
                # during the next unrelated transaction.
                self._state = loaded if loaded is not None else {}
                self._committed = copy.deepcopy(self._state)
                self._apply_failed_body_setting()
                # 作废重载前已拍下、尚未落盘的快照，避免旧保存覆盖外部编辑。
                self._save_seq += 1
                self._persisted_seq = self._save_seq
                # PRF-P1-3：磁盘重载可能换了整套设置，作废每模型缓存。
                self._invalidate_effective_cache_locked()

    def set_cookie_credentials(self, cookie: str = "", project_id: str = "") -> bool:
        return self._credentials.set_legacy_cookie(cookie, project_id)

    # ---------- 通道开关与凭证 ----------

    def enable_web_proxy(self, enabled: bool):
        self.set_channel_mode("web_proxy" if enabled else "api_key")

    def set_channel_mode(self, mode: str) -> str:
        return self._set_channel_mode(mode, initialize=False)

    def _set_channel_mode(self, mode: str, *, initialize: bool) -> str:
        if mode not in ("api_key", "web_proxy", "mixed"):
            raise ValueError("通道必须是 api_key、web_proxy 或 mixed。")
        saved = []
        with self._write_transaction(on_saved=saved.append) as commit:
            if initialize and ("upstream_mode" in self._state or "use_web_proxy" in self._state):
                return self._stored_channel_mode(self._state)
            self._state["upstream_mode"] = mode
            self._state["use_web_proxy"] = mode == "web_proxy"
            commit()
        applied = self._stored_channel_mode(saved[0])
        print(f"🔄 [状态管理器] 当前上游调度模式：{applied}")
        return applied

    @staticmethod
    def _stored_channel_mode(state: dict) -> str:
        mode = state.get("upstream_mode")
        if mode in ("api_key", "web_proxy", "mixed"):
            return mode
        if "use_web_proxy" in state:
            return "web_proxy" if state["use_web_proxy"] else "api_key"
        return app_config.UPSTREAM_MODE

    def get_channel_mode(self, *, committed=True) -> str:
        with self._lock:
            return self._stored_channel_mode(self._committed if committed else self._state)

    def get_runtime_panel_summary(self) -> dict:
        """Masked console fields from one committed publication, never a pending edit."""
        with self._lock:
            state = self._committed
            mode = self._stored_channel_mode(state)
            accounts = self._credentials._cookie_records(state)
            active = next((r for r in accounts if r["enabled"]), None)
            # Empty project on an active row is authoritative. Only an absent
            # active row uses the legacy project (even for old, non-string JSON).
            project = active["project_id"] if active else copy.deepcopy(
                state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or ""))
        cookie = active["cookie"] if active else ""
        return {
            "use_web_proxy": mode == "web_proxy",
            "mode": mode,
            "cookie_accounts": {"total": len(accounts), "enabled": sum(r["enabled"] for r in accounts)},
            "google_cookie": mask_cookie(cookie),
            "google_cookie_configured": bool(cookie),
            "google_project_id": project,
        }

    def get_catalog_routing_inputs(self) -> tuple[str, object, frozenset[str], str | None]:
        """Project catalog routing fields from one publication; never return a credential."""
        with self._lock:
            state = self._committed
            mode = self._stored_channel_mode(state)
            fallback = self._setting_from(state, "cross_channel_fallback", False)
            # Same detached, normalized records as get_cookie_accounts; reduce
            # them after releasing the lock, never returning rows or secrets.
            rows = self._credentials._cookie_records(state)
            legacy = state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or "")
            legacy = legacy if isinstance(legacy, str) else None
        projects = frozenset(row["project_id"] for row in rows if row["enabled"])
        return mode, fallback, projects, legacy if projects == {""} else None

    def configured_channel_label(self) -> str:
        """Display the configured mode, not the provider selected for an attempt."""
        mode = self.get_channel_mode()
        return "mixed" if mode == "mixed" else "cookie" if mode == "web_proxy" else "express"

    def initialize_channel_mode_once(self):
        self._set_channel_mode(app_config.UPSTREAM_MODE, initialize=True)

    def is_web_proxy_enabled(self) -> bool:
        with self._lock:
            return self.get_channel_mode() == "web_proxy"

    def set_google_cookie(self, cookie_str: str):
        self._credentials.set_legacy_cookie(cookie_str, clear=not cookie_str)
        print("🔄 [状态管理器] 谷歌独立 Cookie 已保存到运行状态")

    def get_google_cookie(self) -> str:
        with self._lock:
            return next((r["cookie"] for r in self.get_cookie_accounts() if r["enabled"]), "")

    def set_project_id(self, project_id: str):
        with self._write_transaction() as commit:
            self._state["google_project_id"] = project_id
            commit()
        print(f"🔄 [状态管理器] 项目 ID 已保存: {project_id}")

    def get_project_id(self, *, committed=True) -> str:
        with self._lock:
            state = self._committed if committed else self._state
            return state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or "")

    # ---------- 凭证 CRUD（QUA-P2-6：实现拆至 CredentialsRepository，此处委托转发） ----------

    def get_express_keys(self) -> list:
        return self._credentials.get_express_keys()

    def credential_snapshot(self, kind: str, *, committed=True) -> tuple[list, str]:
        return self._credentials.credential_snapshot(kind, committed=committed)

    def set_express_keys(self, records: list, *, expected_revision: str | None = None,
                         with_revision: bool = False) -> list | tuple[list, str]:
        receipt = self._credentials.set_express_keys(records, expected_revision=expected_revision)
        return receipt if with_revision else receipt[0]

    def update_express_key_project(self, key: str, project_id: str, source: str = "auto", *,
                                   expected: dict | None = None, with_revision: bool = False) -> bool | tuple[list, str]:
        return self._credentials.update_express_key_project(
            key, project_id, source, expected=expected, with_revision=with_revision)

    def import_env_express_keys_once(self, env_keys: list) -> int:
        return self._credentials.import_env_express_keys_once(env_keys)

    def get_cookie_accounts(self, *, committed=True) -> list:
        return self._credentials.get_cookie_accounts(committed=committed)

    def get_cookie_dispatch_account(self, account_id: str) -> dict | None:
        return self._credentials.get_cookie_dispatch_account(account_id)

    def get_cookie_refresh_account(self, account_id: str) -> dict | None:
        return self.get_cookie_dispatch_account(account_id)

    def set_cookie_accounts(self, records: list, *, preserve_cookie_ids: set[str] | None = None,
                            expected_revision: str | None = None, with_revision: bool = False) -> list | tuple[list, str]:
        receipt = self._credentials.set_cookie_accounts(
            records, preserve_cookie_ids=preserve_cookie_ids, expected_revision=expected_revision)
        return receipt if with_revision else receipt[0]

    def import_env_cookie_accounts_once(self) -> int:
        return self._credentials.import_env_cookie_accounts_once()

    def update_cookie_account_cookie(self, account_id: str, new_cookie: str,
                                     *, expected_cookie: str | None = None) -> bool:
        return self._credentials.update_cookie_account_cookie(
            account_id, new_cookie, expected_cookie=expected_cookie)

    @staticmethod
    def _normalize_express_record(item) -> dict:
        # 类级静态别名：tests/test_wire_and_startup_audit 直接经
        # AppState._normalize_express_record 调用（QUA-P2-6 拆分保兼容）。
        return CredentialsRepository._normalize_express_record(item)

    @staticmethod
    def _normalize_cookie_record(item) -> dict:
        # 保留既有类级归一化接口。
        return CredentialsRepository._normalize_cookie_record(item)

    # ---------- 控制台可调设置 ----------

    def get_settings(self, *, committed=True) -> dict:
        """完整设置（内置默认 + 持久化覆盖），保证所有键都存在；返回深拷贝。"""
        with self._lock:
            return self._merged_settings(self._committed if committed else self._state)

    @staticmethod
    def _merged_settings(state: dict) -> dict:
        merged = copy.deepcopy(app_config.DEFAULT_SETTINGS)
        stored = state.get("settings")
        if isinstance(stored, dict):
            for k, v in stored.items():
                if k in merged:
                    if k == "model_overrides":
                        # Saved model settings override individual built-in
                        # fields. A legacy override map (or an unrelated
                        # sampling override) must not erase model defaults.
                        if isinstance(v, dict):
                            for model, override in v.items():
                                if isinstance(override, dict):
                                    merged[k].setdefault(model, {}).update(copy.deepcopy(override))
                    else:
                        merged[k] = copy.deepcopy(v)
            if "proxy_urls" not in stored and "proxy_url" in stored:
                merged["proxy_urls"] = parse_proxy_list(stored["proxy_url"])
            # Migrate legacy switches before model overrides are applied.
            # An explicitly saved modern mode always wins, including request.
            if "native_thinking_mode" not in stored:
                if stored.get("hide_thoughts"):
                    merged["native_thinking_mode"] = "off"
                elif stored.get("thinking_force_console"):
                    merged["native_thinking_mode"] = "console"
        return merged

    @staticmethod
    def _setting_from(state, key, default=None):
        stored = state.get("settings")
        value = (stored.get(key, app_config.DEFAULT_SETTINGS.get(key, default))
                 if isinstance(stored, dict) else app_config.DEFAULT_SETTINGS.get(key, default))
        # Fast scalar path for hot runtime controls; never lend a mutable tree.
        return value if value is None or isinstance(value, (str, int, float, bool)) else copy.deepcopy(value)

    def get_setting(self, key: str, default=None, *, committed=True):
        with self._lock:
            return self._setting_from(self._committed if committed else self._state, key, default)

    def get_committed_setting(self, key: str, default=None):
        """Live runtime control; never expose a draft awaiting disk I/O."""
        with self._lock:
            return self._setting_from(self._committed, key, default)

    def get_committed_settings(self, *keys: str, when_enabled: str | None = None) -> dict:
        """Read one durable view; a disabled feature need not copy its other fields."""
        with self._lock:
            if when_enabled is not None and not self._setting_from(self._committed, when_enabled):
                return {}
            return {key: self._setting_from(self._committed, key) for key in keys}

    def get_raw_stored_setting(self, key: str, default=None, *, fallback_key: str | None = None):
        """只取**用户在控制台持久化保存过**的原始值。

        指定旧字段时，仅在新值缺失或为 None 时，从同一已提交版本读取旧值。

        与 get_setting 的区别：get_setting 在“从未保存过”时会落回
        DEFAULT_SETTINGS（其初始值可能来自环境变量），无法区分
        “保存为空”和“从未保存”。出站代理必须区分这两种情况：
        用户清空代理保存 = 明确要直连，绝不能被环境变量 PROXY_URL 抢回。
        从未保存过（返回 default/None）= 跟随环境变量初始值。
        """
        with self._lock:
            stored = self._committed.get("settings")
            if not isinstance(stored, dict):
                return default
            if fallback_key is not None and stored.get(key) is None:
                key = fallback_key
            return copy.deepcopy(stored[key]) if key in stored else default

    def update_settings(self, patch: dict, *, expected=None) -> dict:
        """合并更新设置，只接受已知键，返回更新后的完整设置。"""
        updated, _ = self.update_settings_with_changes(patch, (), expected=expected)
        return updated

    def update_settings_with_changes(self, patch: dict, watch, *, expected=None) -> tuple[dict, bool]:
        """Compare selected settings at serialized admission and durable completion."""
        if not isinstance(patch, dict):
            return self.get_settings(), False
        # Return this write's durable view, never a subsequently staged draft.
        saved = []
        with self._write_transaction(on_saved=saved.append) as commit:
            # Only None and a plain empty dict are guaranteed to have no checks.
            if expected is not None and (type(expected) is not dict or expected):
                _check_expected_settings(self.get_settings(committed=False), expected)
            previous = self.get_committed_settings(*watch) if watch else {}
            current = self._state.get("settings")
            current = dict(current) if isinstance(current, dict) else {}
            accepted = []
            for k, v in patch.items():
                if k in app_config.DEFAULT_SETTINGS and k != "model_overrides":
                    # 深拷贝入参：写侧存引用、读侧深拷贝的不对称会让复用可变
                    # dict/list 的调用方静默污染内存态（不触发落盘），防御性
                    # 对齐读侧口径（2026-10 补齐）。
                    current[k] = copy.deepcopy(v)
                    accepted.append(k)
            if "proxy_urls" in patch or "proxy_url" in patch:
                proxies = parse_proxy_list(patch.get("proxy_urls") if "proxy_urls" in patch else patch["proxy_url"])
                current["proxy_urls"] = proxies
                current["proxy_url"] = proxies[0] if proxies else ""
            intended = {key: current[key] for key in accepted} if expected is not None else {}
            self._state["settings"] = current
            commit()
        applied = saved[0]
        stored = applied.get("settings")
        # If a reload won before I/O, a guarded edit may acknowledge only the
        # actual accepted values (including canonicalized proxies). Defaults
        # in the merged response do not stand in for explicitly saved fields.
        for key, value in intended.items():
            if (not isinstance(stored, dict)
                    or not _same_settings_tree(stored.get(key, _MISSING_SETTING), value)):
                raise SettingsConflictError(key)
        # A legacy-only edit writes the entire fallback order, not just its first-entry alias.
        if ("proxy_url" in intended and "proxy_urls" not in intended
                and not _same_settings_tree(stored.get("proxy_urls", _MISSING_SETTING), current["proxy_urls"])):
            raise SettingsConflictError("proxy_url")
        updated = self._merged_settings(applied)
        print(f"🔧 [状态管理器] 已更新 {len(accepted)} 项运行时设置。")
        return updated, any(updated[key] != value for key, value in previous.items())

    # ---------- 按模型参数覆盖 ----------

    def get_model_overrides(self) -> dict:
        """Model-specific built-ins plus saved field overrides, matching execution/UI."""
        return self.get_settings()["model_overrides"]

    def get_saved_model_overrides(self) -> dict:
        """User-owned fields only; distinguish inheritance from built-in defaults."""
        with self._lock:
            return copy.deepcopy(_saved_model_map(self._committed))

    def get_model_editor_settings(self) -> tuple[dict, dict]:
        """Capabilities and both override maps must describe the same durable settings."""
        with self._lock:
            return self.get_settings(committed=True), copy.deepcopy(_saved_model_map(self._committed))

    def get_model_override_receipt(self, model_name: str) -> dict:
        with self._lock:
            saved = _saved_model_map(self._committed).get(model_name.strip(), {})
            return model_override_receipt(model_name, saved)

    def set_model_override(self, model_name: str, patch: dict, *, inherit=(), expected=None) -> dict:
        """Existing in-process callers expect just the merged override map."""
        return self.save_model_override(model_name, patch, inherit=inherit, expected=expected)["override"]

    def save_model_override(self, model_name: str, patch: dict, *, inherit=(), expected=None) -> dict:
        model_name = (model_name or "").strip()
        if not model_name or not isinstance(patch, dict):
            return model_override_receipt("", {})
        clean = {k: v for k, v in patch.items() if k in app_config.PER_MODEL_KEYS}
        applied = []
        with self._write_transaction(on_saved=applied.append) as commit:
            settings = self._state.get("settings")
            settings = dict(settings) if isinstance(settings, dict) else {}
            overrides = settings.get("model_overrides")
            overrides = dict(overrides) if isinstance(overrides, dict) else {}
            previous = overrides.get(model_name)
            previous = dict(previous) if isinstance(previous, dict) else {}
            _check_expected_settings(previous, expected)
            # Removal is explicit: null remains a valid 'do not inject' value.
            for key in inherit:
                if key in app_config.PER_MODEL_KEYS:
                    previous.pop(key, None)
            previous.update(copy.deepcopy(clean))
            if previous:
                overrides[model_name] = previous
            else:
                overrides.pop(model_name, None)
            settings["model_overrides"] = overrides
            self._state["settings"] = settings
            commit()
        saved_rows = _saved_model_map(applied[0])
        saved_row = saved_rows.get(model_name, {})
        receipt = model_override_receipt(model_name, saved_row)
        if expected is not None:
            # The public receipt flattens absent and empty rows, but an empty
            # row still owns its key and prevents selecting a fallback.
            matches = _same_settings_tree(saved_row, previous) if previous else model_name not in saved_rows
        else:
            matches = receipt["saved_override"] == previous
        if not matches:
            # Explicit reload won before I/O. Keep the editor's draft and require
            # a fresh comparison instead of acknowledging a write that never landed.
            raise SettingsConflictError(model_name)
        print(f"🔧 [状态管理器] 已保存模型 {model_name} 的专属参数（{len(clean)} 项）。")
        return receipt

    def clear_model_override(self, model_name: str, *, expected: dict | None = None) -> bool:
        model_name = (model_name or "").strip()
        applied = []
        with self._write_transaction(on_saved=applied.append) as commit:
            settings = self._state.get("settings")
            overrides = settings.get("model_overrides") if isinstance(settings, dict) else None
            # A whole-model reset must also notice fields *added* after the
            # editor loaded. Compare user-owned values, not merged defaults.
            saved = overrides.get(model_name, {}) if isinstance(overrides, dict) else {}
            if expected is not None and not _same_editor_value(saved, expected):
                raise SettingsConflictError(model_name)
            if not isinstance(overrides, dict) or model_name not in overrides:
                return False
            overrides.pop(model_name, None)
            settings["model_overrides"] = overrides
            self._state["settings"] = settings
            commit()
        saved_rows = _saved_model_map(applied[0])
        retained = model_name in saved_rows if expected is not None else bool(saved_rows.get(model_name))
        if retained:
            raise SettingsConflictError(model_name)
        print(f"🔧 [状态管理器] 已清除模型 {model_name} 的专属参数。")
        return True

    def _model_view(self, model_name: str, base: dict | None) -> tuple[ModelSettingsBase, ModelOverlay]:
        key = (model_name or "").strip()
        if base is not None:
            # Catalog loops own one coherent settings snapshot; don't consult
            # (or seed) the live cache with values from that caller's snapshot.
            supplied = ModelSettingsBase(base)
            return supplied, supplied.select(key)
        with self._lock:
            revision, committed = self._model_settings_revision, self._committed
        return revision.lookup(key, committed, self._merged_settings)

    def get_model_settings(self, model_name: str, base: dict | None = None) -> dict:
        """Detached runtime policy: global settings + the first matching row, without the override catalog."""
        settings, overlay = self._model_view(model_name, base)
        return settings.project(overlay)

    def get_model_settings_with_owner(self, model_name: str, base: dict | None = None) -> tuple[dict, bool]:
        """A policy and its exact-row ownership from the same snapshot (qualified Search)."""
        settings, overlay = self._model_view(model_name, base)
        return settings.project(overlay), overlay.exact

    def get_effective_settings(self, model_name: str, base: dict | None = None) -> dict:
        """Complete caller-owned settings, including all override rows. Runtime callers need only get_model_settings."""
        settings, overlay = self._model_view(model_name, base)
        return copy.deepcopy(settings.full | overlay.fields)


# 单例模式导出
app_state = AppState()


# ============================================================
# 出站代理统一读取口（热改支持）。新调用使用账号候选列表 + ProxyChain；
# 两个单值 getter 保留给客户端池构造和旧调用方读取第一条。
# ============================================================
# 全局代理解析缓存（2026-11 O-3）：parse_proxy_list 的正则分段在每请求
# 路径上花 0.3~2ms 事件循环 CPU，而输入只在控制台保存设置时变化。按
# 「输入原值」（存储值或环境值）为键做单槽缓存——值相同直接复用，保存
# 动作或运行期改写 config.PROXY_URL/PROXY_URLS（测试口子）自然换键失效。
# 返回副本防调用方改写。
_PROXY_PARSE_CACHE: tuple[str | tuple[str, ...] | None, tuple[str, ...]] = (None, ())


def _cached_parse_proxy_list(stored) -> list:
    global _PROXY_PARSE_CACHE
    if not isinstance(stored, (str, list)) and stored is not None:
        return parse_proxy_list(stored)
    key = tuple(stored) if isinstance(stored, list) else stored
    cached_key, parsed = _PROXY_PARSE_CACHE
    if key != cached_key:
        if isinstance(key, tuple):
            stored = list(key)  # Parse the same snapshot used for the key.
            if not all(isinstance(item, str) for item in key):
                return parse_proxy_list(stored)  # Rare structured imports: never cache mutable objects.
        parsed = tuple(parse_proxy_list(stored))
        # Publish only a complete, successful parse. Concurrent misses may do
        # duplicate work; every caller returns its own matching snapshot.
        _PROXY_PARSE_CACHE = (key, parsed)
    return list(parsed)


def get_effective_proxy_url() -> str:
    """Legacy first-entry view of the global list; saved empty means direct."""
    proxies = get_effective_proxy_urls()
    return proxies[0] if proxies else ""


def get_effective_proxy_urls() -> list[str]:
    """Ordered global candidates; a saved empty list explicitly restores direct access."""
    stored = app_state.get_raw_stored_setting("proxy_urls", fallback_key="proxy_url")
    if stored is None:
        stored = app_config.PROXY_URLS if app_config.PROXY_URLS is not None else app_config.PROXY_URL
    return _cached_parse_proxy_list(stored)


def get_effective_proxy_uris_for_account(record=None) -> list[str]:
    """Account candidates precede globals. Never add an implicit direct fallback.

    An account with no proxies inherits globals. A sole direct sentinel retains
    the old force-direct meaning, regardless of the fallback checkbox.
    """
    global_proxies = get_effective_proxy_urls()
    if not isinstance(record, dict):
        return global_proxies or [""]
    own = parse_proxy_list(record.get("proxies") if "proxies" in record else record.get("proxy", ""))
    if not own:
        return global_proxies or [""]
    if own == ["direct"] or not record.get("proxy_fallback", True):
        return own
    return list(dict.fromkeys(own + global_proxies))


def get_effective_proxy_uri_for_key(key_record=None) -> str:
    """某次请求实际使用的出站代理原始 URI（Key 级优先，全局兑底）。

    优先级：
      ① Key 记录里的 proxy 字段（http/socks5/vless/vmess/trojan/ss/… 任一 URI）；
      ② 填 direct/none/直连 → 强制直连（返回空串，全局代理不生效）；
      ③ 留空 / 无记录 → 跟随全局 get_effective_proxy_url()。
    返回的仍是原始 URI（未做 sing-box 转换），消费方再交给
    proxy_resolver.resolve_proxy_uri() 拿到 httpx 可用的 URL。
    """
    value = get_effective_proxy_uris_for_account(key_record)[0]
    return "" if value == "direct" else value


def mask_proxy_url(url: str) -> str:
    """代理 URI 脱敏（多协议版）：凭据（密码/UUID）整体打码，保留协议与 host:port。

    同时覆盖标准 URL（http/socks5）与分享链接（vless/trojan/ss/…）两种形态；
    vmess（整体 base64）退化为长度标识，解析失败退化为哈希指纹。
    用于启动日志、/healthz 等对外输出，避免凭据落进日志采集或监控截图。
    """
    try:
        from proxy_resolver import mask_proxy_uri
        return mask_proxy_uri(url)
    except Exception:
        return "(已配置，格式无法解析)"

