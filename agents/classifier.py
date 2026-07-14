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


def _text(diag_ctx: dict[str, Any]) -> str:
    return f"{diag_ctx.get('exception', '')}\n{diag_ctx.get('log_excerpt', '')}".strip()


def classify(diag_ctx: dict[str, Any]) -> tuple[str, float]:
    """Return (predicted_category, confidence) for a failure context.

    Confidence is the model's max class probability. Falls back to a safe
    default with 0.0 confidence if the model is missing, so the agent loop
    never crashes on a cold environment.
    """
    text = _text(diag_ctx)
    if not text:
        return _UNKNOWN, 0.0
    try:
        model = _load()
        category = str(model.predict([text])[0])
        try:
            proba = model.predict_proba([text])[0]
            confidence = float(max(proba))
        except Exception:
            confidence = 0.0
        return category, confidence
    except Exception:
        return _UNKNOWN, 0.0
