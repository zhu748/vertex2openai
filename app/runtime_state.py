import copy
import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager

import config as app_config
from config import state_dir as _state_dir_env  # QUA-P2-7：STATE_DIR 单点定义
import state_crypto
from credential_repository import (
    CookieAccountConflictError as CookieAccountConflictError,
    CredentialRevisionConflictError as CredentialRevisionConflictError,
    CredentialsRepository,
)
from failed_request_bodies import FailedRequestBodies, SETTING as FAILED_BODY_SETTING
from model_settings import (
    ModelSettingsRevision,
    model_override_lookup_keys as model_override_lookup_keys,
)
from proxy_config import parse_proxy_list
from proxy_pool import migration_draft, pool_urls, route as bound_proxy_route, route_snapshot, validate_order
from state_channel_mode import ChannelModeMixin
from state_credentials import CredentialsMixin
from state_settings import (
    ModelOverridesMixin,
    same_settings_tree as _same_settings_tree,  # 测试经 runtime_state._same_settings_tree 替换
    SettingsConflictError as SettingsConflictError,
    SettingsMixin,
)
from logger import log

# S-3：允许把状态落到挂载卷，避免 docker compose 重建后设置与 Cookie 全部丢失。
STATE_DIR = _state_dir_env()  # QUA-P2-7：默认值与解析口径收敛到 config.state_dir
STATE_FILE = os.path.join(STATE_DIR, "web_state.json")
_recovery_lock = threading.Lock()


class StatePersistenceError(RuntimeError):
    """A management update could not be durably committed."""








class AppState(ChannelModeMixin, CredentialsMixin, SettingsMixin, ModelOverridesMixin):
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

    def initialize_proxy_pool(self, *, preview=False):
        """Upgrade the entire routing graph before any background jobs can start."""
        with self.write_transaction() as commit:
            state = self.live_state
            if state.get("proxy_schema_version") == 1:
                validate_order(state["proxy_pool"], state["proxy_order"])
                return None
            if "proxy_schema_version" in state:
                raise ValueError("不支持的代理配置版本，未改动状态文件。")
            keys, cookies = self._credentials.migration_accounts(state)
            draft, summary = migration_draft(state, keys, cookies)
            if preview:
                return summary
            if state and os.path.isfile(STATE_FILE):
                # Preserve the original graph for rollback, including when a
                # previously plaintext installation just enabled encryption.
                backup = STATE_FILE + ".pre-pool-" + str(time.time_ns())
                payload = state_crypto.encrypt_state_json(state)
                with open(backup, "x", encoding="utf-8",
                          opener=lambda path, flags: os.open(path, flags, 0o600)) as handle:
                    json.dump(payload, handle, ensure_ascii=False)
                    handle.flush()
                    os.fsync(handle.fileno())
            self._state = draft
            commit()
        log.info(f"[代理池] 沿用 {summary['existing']} 个节点，新增 {summary['added']} 个，"
                 f"专属代理转固定 {summary['fixed']} 个，新增共享节点 {summary['shared']} 个，"
                 f"{summary['following']} 个账号跟随池顺序。")
        return summary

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
            log.info(f"[状态管理器] {_crypto_error}")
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
            log.info("[状态管理器] 已设置 STATE_ENCRYPTION_KEY：本次保存起 "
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
            log.warn(f"[状态管理器] 配置文件内容无效，已备份为 {os.path.basename(backup)}，本次使用内存模式。")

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

    # ---- 供 CredentialsRepository 使用的宿主协议（仓储不直接触碰私有成员） ----
    @property
    def live_state(self) -> dict:
        """当前（可能含未保存修改）的状态字典；每次都现取，因为重载会替换对象。"""
        return self._state

    @property
    def committed_state(self) -> dict:
        """最后一次成功落盘的状态快照。"""
        return self._committed

    @property
    def state_lock(self) -> threading.RLock:
        """读写状态字典时持有的可重入锁。"""
        return self._lock

    @property
    def has_inflight_save(self) -> bool:
        """是否有尚未写完的落盘任务。"""
        return bool(self._inflight)

    def write_transaction(self, *, on_saved=None):
        """与 `_write_transaction` 相同的落盘事务，供仓储以公开接口进入。"""
        return self._write_transaction(on_saved=on_saved)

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
                log.warn(f"[状态管理器] 无法保存状态到磁盘: {exc}")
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

    # ---------- 通道开关与凭证 ----------

    # ---------- 凭证 CRUD（QUA-P2-6：实现拆至 CredentialsRepository，此处委托转发） ----------

    # ---------- 控制台可调设置 ----------

    # ---------- 按模型参数覆盖 ----------


# 单例模式导出
app_state = AppState()


# ============================================================
# 出站代理统一读取口（热改支持）。新调用使用账号候选列表 + ProxyChain；
# 两个单值 getter 保留给客户端池构造和旧调用方读取第一条。
# ============================================================
# 仅为启动迁移前的独立调用缓存旧配置。运行时直接读取已提交的节点顺序。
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
    """Preferred exit for callers that accept a single proxy."""
    proxies = get_effective_proxy_urls()
    return proxies[0] if proxies else ""


def get_effective_proxy_urls() -> list[str]:
    """Enabled pool entries in order. Only an empty pool defaults to direct access."""
    state = getattr(app_state, "committed_state", {})
    if "proxy_order" in state:
        return pool_urls(state)
    # Read legacy state only before the startup migration.
    stored = app_state.get_raw_stored_setting("proxy_urls", fallback_key="proxy_url")
    if stored is None:
        stored = app_config.PROXY_URLS if app_config.PROXY_URLS is not None else app_config.PROXY_URL
    return _cached_parse_proxy_list(stored)


def get_effective_proxy_route_for_account(record=None) -> tuple[list[dict], dict | None]:
    """Return (entries, binding_info) from one immutable published pool snapshot."""
    state = getattr(app_state, "committed_state", {})
    if "proxy_order" in state:
        return route_snapshot(state, record)
    uris = get_effective_proxy_uris_for_account(record)
    return [{"uri": uri, "node_id": "", "version": ""} for uri in uris], None


def get_effective_proxy_uris_for_account(record=None) -> list[str]:
    """Use a single published pool snapshot for the lifetime of a chain."""
    state = getattr(app_state, "committed_state", {})
    if "proxy_order" in state:
        return bound_proxy_route(state, record)
    # Pre-migration compatibility for standalone callers reading old state.
    if isinstance(record, dict):
        own = parse_proxy_list(record.get("proxies") if "proxies" in record else record.get("proxy", ""))
        if own:
            if own == ["direct"] or not record.get("proxy_fallback", True):
                return own
            return list(dict.fromkeys(own + get_effective_proxy_urls()))
    return get_effective_proxy_urls() or [""]


def get_effective_proxy_uri_for_key(key_record=None) -> str:
    """首选出口，显式直连用空字符串表示。"""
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

