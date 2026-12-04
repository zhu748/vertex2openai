"""Cookie 通道优化项的回归测试：

- gRPC 状态码 → HTTP 映射优先于文本关键词
- Cookie 失效关键词收窄（安全拒绝类文案不再误报）
- querySignature / clientVersion / authuser 控制台热覆盖
- 多 Cookie 账号健康隔离（连续失败冷却、成功清零、全冷却回退）
- usage 字符级粗估（CJK 计法）与开关行为
- 重试指数退避模式
"""

import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))
os.chdir(APP_DIR)

from cookie_auth import (  # noqa: E402
    DEFAULT_CLIENT_VERSION,
    STREAM_GENERATE_QUERY_SIGNATURE,
    get_authuser,
    get_client_version,
    get_stream_query_signature,
)


class GrpcStatusMappingTests(unittest.TestCase):
    def test_grpc_resource_exhausted_maps_to_429(self):
        from upstreams.cookie_transport import api_error_details
        data = {"message": "Resource exhausted.",
                "extensions": {"status": {"code": 8, "message": "Resource exhausted."}}}
        code, message = api_error_details(data)
        self.assertEqual(code, 429)
        self.assertEqual(message, "Resource exhausted.")

    def test_grpc_permission_denied_maps_to_403(self):
        from upstreams.cookie_transport import api_error_details
        data = {"message": "Permission denied.",
                "extensions": {"status": {"code": 7}}}
        code, _ = api_error_details(data)
        self.assertEqual(code, 403)

    def test_grpc_unauthenticated_maps_to_401(self):
        from upstreams.cookie_transport import api_error_details
        code, _ = api_error_details({"message": "x", "extensions": {"status": {"code": 16}}})
        self.assertEqual(code, 401)

    def test_top_level_code_wins_over_grpc(self):
        from upstreams.cookie_transport import api_error_details
        code, _ = api_error_details({"message": "x", "code": 503, "extensions": {"status": {"code": 8}}})
        self.assertEqual(code, 503)

    def test_text_fallback_when_no_structured_code(self):
        from upstreams.cookie_transport import api_error_details
        code, _ = api_error_details({"message": "Too many requests, please retry."})
        self.assertEqual(code, 429)
        code, _ = api_error_details({"message": "something odd"})
        self.assertEqual(code, 502)

    def test_auth_permission_text_fallback_maps_to_403(self):
        # 2026-11 P2-1 回归：无结构化 code 时，Cookie/项目权限类文案要
        # 归类 403（触发续期提示与账号隔离），而不是落进 429/502 兜底。
        from upstreams.cookie_transport import api_error_details
        for message in ("Permission denied on resource",
                        "Request had invalid credentials",
                        "requires billing to be enabled",
                        "project not found or access denied"):
            with self.subTest(message=message):
                code, _ = api_error_details({"message": message})
                self.assertEqual(code, 403, message)
        # 结构化信号仍优先于文本：显式 429 + 权限文案 → 429（不误隔离）。
        code, _ = api_error_details({"code": 429, "message": "permission denied quota"})
        self.assertEqual(code, 429)

    def test_usage_estimation_counts_thought_exactly_once(self):
        # 2026-11 C-1 核验回归：流式（元数据片段，含 thought 项）与非流式
        # （full_text + reasoning_text）两条估算路径必须给出**相同**的
        # completion 估算——思考文本恰好计一次。评审报告曾疑有双计，
        # 实测两条路径口径一致；本测试锁定该不变量，防止未来分叉。
        from upstreams.cookie_delivery import _final_usage, _stream_usage_fragments
        from thought_signatures import ordinary_part_metadata
        request = SimpleNamespace(
            messages=[{"role": "user", "content": "hello world"}])
        meta = [
            ordinary_part_metadata("text", "answer body text", None),
            ordinary_part_metadata("thought", "thinking hard about the problem", None),
        ]
        with mock.patch.object(
            __import__("runtime_state", fromlist=["app_state"]).app_state,
            "get_setting", return_value=True):
            streaming = _final_usage(
                None, request,
                _stream_usage_fragments("", meta))
            nonstream = _final_usage(
                None, request, "answer body text",
                "thinking hard about the problem")
        self.assertEqual(streaming.get("completion_tokens"),
                         nonstream.get("completion_tokens"))
        self.assertGreater(streaming.get("completion_tokens", 0), 0)
        self.assertTrue(streaming.get("estimated"))


class CookieKeywordNarrowingTests(unittest.TestCase):
    def test_safety_denial_text_not_cookie_expired(self):
        from upstreams.cookie_transport import is_cookie_expired_error
        self.assertFalse(is_cookie_expired_error("Request denied by safety system"))
        self.assertFalse(is_cookie_expired_error("permission scope too broad"))

    def test_real_auth_failures_still_detected(self):
        from upstreams.cookie_transport import is_cookie_expired_error
        self.assertTrue(is_cookie_expired_error("Permission denied on resource"))
        self.assertTrue(is_cookie_expired_error("Login Required"))
        self.assertTrue(is_cookie_expired_error("session expired"))
        self.assertTrue(is_cookie_expired_error("Request had invalid credentials"))


class HotConfigTests(unittest.TestCase):
    def test_signature_defaults(self):
        with mock.patch("runtime_state.app_state.get_committed_settings", return_value={}), \
             mock.patch("runtime_state.app_state.get_setting", return_value=""):
            self.assertEqual(get_stream_query_signature(), STREAM_GENERATE_QUERY_SIGNATURE)
            self.assertEqual(get_client_version(), DEFAULT_CLIENT_VERSION)
            self.assertEqual(get_authuser(), "0")

    def test_signature_override_wins(self):
        with mock.patch("runtime_state.app_state.get_committed_settings", return_value={
            "cookie_query_signature": "NEW/SIGNATURE==", "cookie_client_version": "version-override",
        }), mock.patch("runtime_state.app_state.get_setting", return_value="1"):
            self.assertEqual(get_stream_query_signature(), "NEW/SIGNATURE==")
            self.assertEqual(get_client_version(), "version-override")
            self.assertEqual(get_authuser(), "1")

    def test_probe_body_uses_hot_signature(self):
        from upstreams.cookie_request import build_probe_body
        with mock.patch("runtime_state.app_state.get_committed_settings", return_value={
            "cookie_query_signature": "sig-override", "cookie_client_version": "version-override",
        }) as snapshot:
            body = build_probe_body("proj-x")
        snapshot.assert_called_once_with("cookie_query_signature", "cookie_client_version")
        self.assertEqual(body["querySignature"], "sig-override")
        self.assertEqual(body["requestContext"]["clientVersion"], "version-override")
        model = body["variables"]["model"]
        self.assertIn("proj-x", model)
        self.assertIn("__cookie_health_probe__", model)


class AccountHealthIsolationTests(unittest.TestCase):
    def _manager_with_accounts(self, *accounts):
        import credential_manager
        records = [{"id": f"a{i}", "cookie": f"c{i}", "project_id": "p", "enabled": True,
                    "note": f"acc{i}"} for i in accounts]
        mgr = credential_manager.CredentialManager()
        return mgr, mock.patch.object(credential_manager.app_state, "get_cookie_accounts",
                                      return_value=records)

    def test_failures_below_threshold_keep_account_selected(self):
        mgr, patcher = self._manager_with_accounts(0)
        with patcher:
            mgr.record_cookie_auth_failure("a0")
            mgr.record_cookie_auth_failure("a0")
            record = mgr.get_cookie_record()
        self.assertEqual(record["id"], "a0")

    def test_threshold_puts_account_into_cooldown(self):
        import credential_manager
        mgr, patcher = self._manager_with_accounts(0, 1)
        with patcher:
            for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD):
                mgr.record_cookie_auth_failure("a0")
            # a0 冷却中：唯一健康账号是 a1；随机选择也应落在 a1
            for _ in range(10):
                record = mgr.get_cookie_record()
                self.assertEqual(record["id"], "a1")

    def test_success_resets_failures(self):
        import credential_manager
        mgr, patcher = self._manager_with_accounts(0)
        with patcher:
            for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD - 1):
                mgr.record_cookie_auth_failure("a0")
            mgr.record_cookie_success("a0")
            for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD - 1):
                mgr.record_cookie_auth_failure("a0")
            # 成功清零后，未达到阈值连续失败，账号仍可选
            self.assertEqual(mgr.get_cookie_record()["id"], "a0")

    def test_all_cooldown_falls_back_to_full_pool(self):
        import credential_manager
        mgr, patcher = self._manager_with_accounts(0)
        with patcher:
            for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD):
                mgr.record_cookie_auth_failure("a0")
            record = mgr.get_cookie_record()
        self.assertEqual(record["id"], "a0")  # 全冷却回退：宁可再试也不拒服务

    def test_cooldown_expires(self):
        import credential_manager
        mgr, patcher = self._manager_with_accounts(0, 1)
        with patcher:
            for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD):
                mgr.record_cookie_auth_failure("a0")
            with mock.patch("credential_manager.time.time",
                            return_value=__import__("time").time() + credential_manager.COOKIE_COOLDOWN_SECONDS + 1):
                ids = {mgr.get_cookie_record()["id"] for _ in range(20)}
            self.assertIn("a0", ids)  # 冷却到期后 a0 重新参与

    def test_snapshot_reports_cooldown(self):
        import credential_manager
        mgr, _ = self._manager_with_accounts(0)
        for _ in range(credential_manager.COOKIE_AUTH_FAILURE_THRESHOLD):
            mgr.record_cookie_auth_failure("a0")
        snap = mgr.cookie_health_snapshot()
        self.assertGreater(snap["a0"]["cooldown_remaining"], 0)


class UsageEstimationTests(unittest.TestCase):
    def test_cjk_and_ascii_mix(self):
        from usage import estimate_token_count
        self.assertEqual(estimate_token_count(""), 0)
        self.assertEqual(estimate_token_count("你好世界"), 4)            # 4 CJK = 4
        self.assertEqual(estimate_token_count("abcdefgh"), 2)            # 8 ASCII / 4
        mixed = estimate_token_count("你好abcd")                          # 2 CJK + 4 ASCII
        self.assertEqual(mixed, 2 + 1)

    def test_estimate_flag_and_off_by_default(self):
        from usage import estimate_usage
        est = estimate_usage("hello world", "你好")
        self.assertTrue(est["estimated"])
        self.assertEqual(est["prompt_tokens"], 3)
        self.assertEqual(est["completion_tokens"], 2)
        self.assertEqual(est["total_tokens"], 5)

    def test_final_usage_respects_switch(self):
        from upstreams.cookie_delivery import _final_usage
        request = SimpleNamespace(messages=[SimpleNamespace(content="你好", role="user")])
        with mock.patch("upstreams.cookie_proxy.app_state.get_setting", return_value=False):
            usage = _final_usage(None, request, "回复")
        self.assertEqual(usage, {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})
        with mock.patch("upstreams.cookie_proxy.app_state.get_setting", return_value=True):
            usage = _final_usage(None, request, "回复")
        self.assertTrue(usage["estimated"])
        self.assertGreater(usage["total_tokens"], 0)

    def test_real_metadata_never_estimated(self):
        from upstreams.cookie_delivery import _final_usage
        meta = {"promptTokenCount": 10, "candidatesTokenCount": 5, "totalTokenCount": 15}
        request = SimpleNamespace(messages=[])
        with mock.patch("upstreams.cookie_proxy.app_state.get_setting", return_value=True):
            usage = _final_usage(meta, request, "文本")
        self.assertNotIn("estimated", usage)
        self.assertEqual(usage["total_tokens"], 15)


class RetryBackoffModeTests(unittest.TestCase):
    def test_fixed_mode_ignores_attempt(self):
        from retry_policy import _retry_delay_value
        with mock.patch("retry_policy.app_state.get_committed_setting", return_value="fixed"):
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 0, 0.0), 5.0)
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 4, 0.0), 5.0)

    def test_exponential_mode_grows_and_caps(self):
        from retry_policy import _retry_delay_value
        with mock.patch("retry_policy.app_state.get_committed_setting", return_value="exponential"):
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 0, 0.0), 5.0)
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 1, 0.0), 10.0)
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 2, 0.0), 20.0)
            self.assertAlmostEqual(_retry_delay_value(None, 5.0, 30, 0.0), 120.0)  # 封顶


class SapisidHashTests(unittest.TestCase):
    """三段式 SAPISIDHASH 认证头契约（自 scripts/smoke_final.py 移植并加固）。

    浏览器实现要求三段（SAPISIDHASH / SAPISID1PHASH / SAPISID3PHASH）
    共用同一秒的时间戳；hash = SHA1("<ts> <value> <origin>")。
    """

    def test_three_segments_share_one_timestamp(self):
        from cookie_auth import build_authorization_header
        cookie = "SAPISID=aaa; __Secure-1PAPISID=bbb; __Secure-3PAPISID=ccc; SID=ddd"
        auth = build_authorization_header(cookie)
        self.assertIsNotNone(auth)
        stamps = {seg.split("_", 1)[0] for seg in auth.split(" ") if "_" in seg}
        self.assertEqual(len(stamps), 1, f"三段必须共用同一时间戳，实际 {stamps}")

    def test_hash_matches_documented_formula(self):
        import hashlib
        from cookie_auth import SAPISIDHASH_ORIGIN, build_authorization_header
        cookie = "SAPISID=alpha; __Secure-1PAPISID=beta; __Secure-3PAPISID=gamma; SID=ddd"
        auth = build_authorization_header(cookie)
        tokens = auth.split(" ")
        main, one_p, three_p = tokens[1], tokens[3], tokens[5]
        ts = main.split("_", 1)[0]

        def expected(value):
            digest = hashlib.sha1(f"{ts} {value} {SAPISIDHASH_ORIGIN}".encode()).hexdigest()
            return f"{ts}_{digest}"

        self.assertEqual(main, expected("alpha"))
        self.assertEqual(one_p, expected("beta"))
        self.assertEqual(three_p, expected("gamma"))

    def test_missing_segments_fall_back_to_primary(self):
        from cookie_auth import build_authorization_header
        # 只有 SAPISID：三段都回退到 primary 值，仍能生成完整三段
        auth = build_authorization_header("SAPISID=solo; SID=ddd")
        self.assertIsNotNone(auth)
        tokens = auth.split(" ")
        self.assertEqual(tokens[1], tokens[3])
        self.assertEqual(tokens[1], tokens[5])

    def test_no_sapisid_family_returns_none(self):
        from cookie_auth import build_authorization_header
        self.assertIsNone(build_authorization_header("SID=ddd; HSID=eee"))
        self.assertIsNone(build_authorization_header(""))


if __name__ == "__main__":
    unittest.main()
