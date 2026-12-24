"""Static sync checks for per-model console controls and the offline DOM harness.

- `app/templates/dashboard.html` 的 `fieldset.model-scope-section` 模型级控件 ID
  必须与 `config.PER_MODEL_KEYS` 完全一致；
- `scripts/verify_console_forms.cjs` 的 mock settings 必须覆盖小猫套壳键，且
  `model_keys` 不能再手抄漏键（允许从 DOM 推导）。
"""

from html.parser import HTMLParser
from pathlib import Path
import re

import config

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "app" / "templates" / "dashboard.html"
VERIFY_FORMS = ROOT / "scripts" / "verify_console_forms.cjs"


class _ModelScopeControls(HTMLParser):
    """收集 `fieldset.model-scope-section` 内会被当作模型级参数提交的控件 ID。"""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self._depth = 0
        self._controls = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "fieldset":
            if self._depth:
                self._depth += 1
            elif "model-scope-section" in (attributes.get("class") or "").split():
                self._depth = 1
            return
        if not self._depth or tag not in {"input", "select", "textarea"}:
            return
        ident = attributes.get("id")
        # `model-sel` 是编辑作用域选择器；`data-local` 是仅影响本页显示的开关。
        # 与 console-forms.js 的 controls()/readField() 过滤规则保持一致。
        if not ident or ident == "model-sel" or "data-local" in attributes:
            return
        self._controls.append(ident)

    def handle_endtag(self, tag):
        if tag == "fieldset" and self._depth:
            self._depth -= 1

    @property
    def controls(self):
        return self._controls


def _model_scope_controls():
    parser = _ModelScopeControls()
    parser.feed(DASHBOARD.read_text(encoding="utf-8"))
    return parser.controls


def _balanced_body(text, open_index, opener, closer):
    depth = 0
    quote = None
    escaped = False
    for index in range(open_index, len(text)):
        char = text[index]
        if quote:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in "'\"`":
            quote = char
        elif char == opener:
            depth += 1
        elif char == closer:
            depth -= 1
            if depth == 0:
                return text[open_index + 1 : index]
    raise AssertionError("unbalanced literal in verify_console_forms.cjs")


def _model_keys_literal(text):
    """手抄 `model_keys:[...]` 时返回字符串元素；DOM 推导表达式返回 None。"""
    match = re.search(r"\bmodel_keys\s*:\s*\[", text)
    if not match:
        return None
    body = _balanced_body(text, match.end() - 1, "[", "]")
    if not re.fullmatch(r"[\s,'\"A-Za-z0-9_\-]+", body):
        return None
    return re.findall(r"['\"]([A-Za-z0-9_\-]+)['\"]", body)


def _mock_settings_region(text):
    start = text.find("const settings")
    end = text.find("console-settings", start)
    assert start != -1 and end != -1, "verify_console_forms.cjs 缺少 mock settings 区域"
    return text[start:end]


def test_dashboard_model_scope_controls_match_per_model_keys():
    controls = _model_scope_controls()
    assert len(controls) == len(set(controls)), "model-scope-section 存在重复控件 ID"
    assert set(controls) == set(config.PER_MODEL_KEYS)


def test_verify_console_forms_mocks_meow_wrap_settings():
    region = _mock_settings_region(VERIFY_FORMS.read_text(encoding="utf-8"))
    for key in ("meow_wrap_enabled", "meow_wrap_custom_persona"):
        assert re.search(rf"\b{key}\b", region), f"mock settings 缺少 {key}"


def test_verify_console_forms_covers_model_keys_without_hand_copy():
    text = VERIFY_FORMS.read_text(encoding="utf-8")
    literal_keys = _model_keys_literal(text)
    if literal_keys is not None:
        missing = set(config.PER_MODEL_KEYS) - set(literal_keys)
        assert not missing, f"verify_console_forms.cjs 手抄 model_keys 漏键: {sorted(missing)}"
        return
    # task-11 改为从 dashboard 的 fieldset.model-scope-section 推导模型键。
    assert "model-scope-section" in text, "缺少 fieldset.model-scope-section 推导"
    assert "data-local" in text, "推导未排除 data-local 控件"
    assert "model-sel" in text, "推导未排除 model-sel"
    assert re.search(r"querySelector(?:All)?\s*\(", text), "缺少 DOM 控件查询"
    region = _mock_settings_region(text)
    for key in ("meow_wrap_enabled", "meow_wrap_custom_persona"):
        assert re.search(rf"\b{key}\b", region), f"mock settings 缺少 {key}"
