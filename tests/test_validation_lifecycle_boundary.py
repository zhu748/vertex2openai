"""Scalar configuration validation must not open runtime state or own service shutdown."""
import os
from pathlib import Path
import subprocess
import sys


def test_scalar_validation_is_not_a_service_startup(tmp_path):
    # A clean interpreter matters: the normal test process has already imported main.
    # AppState's real startup removes its own abandoned temp files. A separate
    # read-only validation process must not do that to a shared state volume.
    marker = tmp_path / ".web_state-offline.tmp"
    marker.write_text("synthetic pending write")
    run = subprocess.run([sys.executable, "-I", "-c", """
import os
import sys
sys.path.insert(0, sys.argv[1])
observed = []
def audit(event, args):
    if event in {"open", "os.listdir", "os.remove"} and args and isinstance(args[0], str):
        if args[0] == os.environ["STATE_DIR"] or args[0].startswith(os.environ["STATE_DIR"] + os.sep):
            observed.append(event)
sys.addaudithook(audit)
import settings_validation as v
assert v.validate_settings_patch({"default_temperature": .5}) is None
assert v.validate_global_settings_patch({"retry_max": 2}) is None
assert v.validate_global_settings_patch({"proxy_urls": ["direct"]}) is None
for label in ("sdk", "node", "gcloud", "custom"):
    assert v.validate_global_settings_patch({"express_ua_profile": label}) is None
for label in ("CUSTOM", "unknown", [], 5, None):
    assert v.validate_global_settings_patch({"express_ua_profile": label})["field"] == "express_ua_profile"
assert os.path.exists(sys.argv[2]), "scalar validation ran state-directory cleanup"
assert not observed, observed
assert not {"proxy_resolver", "keepalive", "runtime_state", "express_fingerprint", "google.genai"}.intersection(sys.modules)
""", str(Path(__file__).resolve().parents[1] / "app"), str(marker)], cwd=tmp_path, env={
        "PATH": os.defpath, "HOME": str(tmp_path), "STATE_DIR": str(tmp_path),
    }, capture_output=True, text=True, timeout=15, check=False)
    assert run.returncode == 0, run.stderr
