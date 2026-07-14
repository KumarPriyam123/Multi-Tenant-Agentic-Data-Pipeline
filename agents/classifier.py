"""Error classifier — routes a failure to one of the 6 categories.

Loads ml/error_model.pkl once (lazily) and predicts from the diagnosis context's
log excerpt + exception. The classifier ROUTES; the LLM explains (invariant:
don't merge these responsibilities).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

_MODEL_PATH = Path(__file__).parent.parent / "ml" / "error_model.pkl"
_model: Any = None
_UNKNOWN = "data_quality"  # safe default if the model is unavailable


def _load() -> Any:
    global _model
    if _model is None:
        import joblib  # noqa: PLC0415

        _model = joblib.load(_MODEL_PATH)
    return _model


def classify(diag_ctx: dict[str, Any]) -> str:
    """Return the predicted error category for a failure context.

    Falls back to a safe default if the model is missing so the agent loop never
    crashes on a cold environment.
    """
    text = f"{diag_ctx.get('exception', '')}\n{diag_ctx.get('log_excerpt', '')}".strip()
    if not text:
        return _UNKNOWN
    try:
        return str(_load().predict([text])[0])
    except Exception:
        return _UNKNOWN
