"""通道模式与面板摘要的 AppState 方法组（自 runtime_state.AppState 拆出）。

Mixin 只依赖宿主 self 上的状态锁、已提交快照与写事务；AppState 仍是
对外的唯一门面（runtime_state.app_state）。
"""
import copy

import config as app_config
from credential_config import mask_cookie
from logger import log
from proxy_pool import available_in


class ChannelModeMixin:
    def set_cookie_credentials(self, cookie: str = "", project_id: str = "") -> bool:
        return self._credentials.set_legacy_cookie(cookie, project_id)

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
        log.info(f"[状态管理器] 当前上游调度模式：{applied}")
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
            accounts = self._credentials.cookie_records(state)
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
            rows = self._credentials.cookie_records(state)
            legacy = state.get("google_project_id", app_config.GOOGLE_PROJECT_ID or "")
            legacy = legacy if isinstance(legacy, str) else None
        projects = frozenset(row["project_id"] for row in rows if row["enabled"] and available_in(state, row))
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
