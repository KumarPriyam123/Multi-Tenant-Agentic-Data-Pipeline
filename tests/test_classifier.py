"""Phase 5 acceptance: error classifier >= 0.85 held-out accuracy.

Loads the saved model and evaluates it on the SAME held-out split used at
train time (shared TEST_SIZE / RANDOM_STATE), so this is a clean generalisation
check with no train/test leakage.

Skips with a clear message if the model/dataset are missing — build them with:
    python ml/make_dataset.py && python ml/train.py
"""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("sklearn")

import joblib  # noqa: E402
from sklearn.metrics import accuracy_score  # noqa: E402

from ml.make_dataset import CATEGORIES  # noqa: E402
from ml.train import load_dataset, split  # noqa: E402

_MODEL = Path(__file__).parent.parent / "ml" / "error_model.pkl"
_DATASET = Path(__file__).parent.parent / "ml" / "error_dataset.csv"

_missing = not (_MODEL.exists() and _DATASET.exists())
requires_model = pytest.mark.skipif(
    _missing, reason="run: python ml/make_dataset.py && python ml/train.py"
)


@requires_model
def test_classifier_holdout_accuracy() -> None:
    df = load_dataset()
    _, X_te, _, y_te = split(df)

    clf = joblib.load(_MODEL)
    acc = accuracy_score(y_te, clf.predict(X_te))
    assert acc >= 0.85, f"held-out accuracy {acc:.4f} < 0.85"


@requires_model
def test_dataset_covers_six_categories() -> None:
    df = load_dataset()
    assert set(df["label"].unique()) == set(CATEGORIES)
    # each class carries enough signal to be learnable
    assert df["label"].value_counts().min() >= 30


@requires_model
def test_model_predicts_known_signatures() -> None:
    clf = joblib.load(_MODEL)
    cases = {
        "psycopg2.OperationalError: could not connect to server: Connection refused": "connection_error",
        "ValueError: could not convert string to float: 'N/A'": "data_quality",
        "psycopg2.errors.NotNullViolation: null value in column \"email\" violates not-null constraint": "null_violation",
        "FATAL: password authentication failed for user \"tenant_a_admin\"": "auth_failure",
    }
    for text, expected in cases.items():
        assert clf.predict([text])[0] == expected, f"{text!r} -> expected {expected}"
