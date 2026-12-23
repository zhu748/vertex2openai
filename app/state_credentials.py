"""凭据 CRUD 的 AppState 方法组（自 runtime_state.AppState 拆出）。

存储与持久化仍由宿主的写事务完成；记录规范化（_normalize_*_record）随组迁移。
"""
import config as app_config
from credential_repository import CredentialsRepository
from logger import log


class CredentialsMixin:
    def set_google_cookie(self, cookie_str: str):
        self._credentials.set_legacy_cookie(cookie_str, clear=not cookie_str)
        log.info("[状态管理器] 谷歌独立 Cookie 已保存到运行状态")

    def get_google_cookie(self) -> str:
        with self._lock:
            return next((r["cookie"] for r in self.get_cookie_accounts() if r["enabled"]), "")

    def set_project_id(self, project_id: str):
        with self._write_transaction() as commit:
            self._state["google_project_id"] = project_id
            commit()
        log.info(f"[状态管理器] 项目 ID 已保存: {project_id}")

    def get_project_id(self, *, committed=True) -> str:
        with self._lock:
            state = self._committed if committed else self._state
            return state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or "")

    def get_express_keys(self) -> list:
        return self._credentials.get_express_keys()

    def proxy_accounts(self, state: dict) -> dict:
        return self._credentials.proxy_accounts(state)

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
