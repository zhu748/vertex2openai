"""The mounted smoke check and full pytest suite have separate finite budgets."""
import subprocess
from types import SimpleNamespace

import pytest

from scripts import check_project


CANARY = ["-m", "pytest", "-q", "tests/test_security_hardening_round.py::SecurityHeadersTest::"
          "test_json_api_responses_carry_nosniff_and_referrer_policy"]
FULL_SUITE = ["-m", "pytest", "tests/", "-q"]


@pytest.mark.parametrize(("timed_out", "seconds"), [(None, None), (CANARY, 10), (FULL_SUITE, 360),
                                                     (["-m", "ruff"], 120)])
def test_timeouts_remain_failures_with_diagnostics_and_checks_continue(
    monkeypatch, capsys, timed_out, seconds,
):
    calls = []

    def run(command, *, cwd, capture_output, text, timeout):
        assert cwd == check_project.ROOT and capture_output and text
        args = command[1:]
        calls.append((args, timeout))
        if timed_out and args[:len(timed_out)] == timed_out and len(
            [values for values, _ in calls if values[:len(timed_out)] == timed_out]
        ) == 1:
            # TimeoutExpired exposes bytes even though the subprocess is in text mode.
            raise subprocess.TimeoutExpired(command, timeout, output=b"partial output\n",
                                            stderr="正在运行\n".encode())
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(check_project, "subprocess", SimpleNamespace(
        run=run, TimeoutExpired=subprocess.TimeoutExpired,
    ))
    assert check_project.main() == int(timed_out is not None)
    assert len(calls) == 10
    assert calls[0] == (CANARY, 10)
    assert calls[-1] == (["scripts/probe_sdk_channel_profiles.py"], 120)
    assert [(args, limit) for args, limit in calls if limit != 120] == [
        (CANARY, 10), (FULL_SUITE, 360)
    ]
    captured = capsys.readouterr()
    if timed_out:
        assert "9/10 组检查通过" in captured.out
        assert "partial output" in captured.out
        assert f"检查超时（{seconds} 秒）" in captured.err
        assert "正在运行" in captured.err
    else:
        assert "10/10 组检查通过" in captured.out
        assert captured.err == ""
