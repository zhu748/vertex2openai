"""Safety-rating HTML presentation for ordinary chat completions."""

import html
from typing import Any, Optional, Tuple

import config as app_config
from runtime_state import app_state

_SAFETY_STYLE = (
    "<style>.cb{border:1px solid #444;margin:10px;border-radius:4px;background:#111}"
    ".cb summary{padding:8px;cursor:pointer;background:#222}"
    ".cb pre{margin:0;padding:10px;border-top:1px solid #444;white-space:pre-wrap}</style>"
)


def rating_fields(rating: Any) -> Tuple[str, str, Optional[float], Optional[float]]:
    """Normalize an Express SDK rating object or Cookie GraphQL dict into display fields."""

    def _enum_name(value: Any) -> str:
        return getattr(value, "name", None) or (str(value) if value is not None else "")

    if isinstance(rating, dict):
        cat = str(rating.get("category") or "")
        prob = str(rating.get("probability") or "")
        prob_score, sev_score = rating.get("probabilityScore"), rating.get("severityScore")
    else:
        cat = _enum_name(getattr(rating, "category", None))
        prob = _enum_name(getattr(rating, "probability", None))
        prob_score = getattr(rating, "probability_score", None)
        sev_score = getattr(rating, "severity_score", None)
    cat = cat.replace("HARM_CATEGORY_", "").replace("_", " ").title()
    return (
        cat,
        prob,
        (prob_score if isinstance(prob_score, (int, float)) else None),
        (sev_score if isinstance(sev_score, (int, float)) else None),
    )


def format_safety_ratings_html(safety_ratings: list) -> str:
    """Render escaped safety ratings HTML for ordinary chat output."""
    if not safety_ratings:
        return ""
    # Missing probability_score values (common for JAILBREAK) sort as -1 so max() never hits TypeError.
    normalized = [rating_fields(r) for r in safety_ratings]
    highest = max(normalized, key=lambda t: t[2] if t[2] is not None else -1.0)
    highest_score = highest[2] if highest[2] is not None else -1.0

    if highest_score < 0:
        color = "#888"
    elif highest_score <= 0.33:
        color = "#0f8"
    elif highest_score <= 0.66:
        color = "yellow"
    else:
        color = "#bf555d"

    def _fmt(cat: str, prob: str, prob_score: Optional[float], sev_score: Optional[float]) -> str:
        ps_s = f"{prob_score:.7f}" if prob_score is not None else "None"
        ss_s = f"{sev_score:.8f}" if sev_score is not None else "None"
        return f"{cat}: {prob} (Score: {ps_s}, Severity: {ss_s})"

    summary_line = html.escape(_fmt(*highest))
    all_ratings_str = html.escape("\n".join(_fmt(*t) for t in normalized))
    return (
        f"{_SAFETY_STYLE}"
        f"<details class='cb'>"
        f"<summary style='color:{color}'>{summary_line} ▼</summary>"
        f"<pre>\n--- Safety Ratings ---\n{all_ratings_str}\n</pre>"
        f"</details>"
    )


def safety_ratings_presentation(ratings: Any, *, structured_output: bool) -> str:
    """Decorate ordinary chat only; machine-readable payloads must stay intact."""
    if structured_output or not ratings:
        return ""
    enabled = app_state.get_setting("safety_score", app_config.SAFETY_SCORE)
    return format_safety_ratings_html(ratings) if enabled else ""
