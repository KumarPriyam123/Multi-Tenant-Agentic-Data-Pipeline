"""Phase 5 acceptance: error classifier >= 0.85 held-out accuracy.

Self-contained — builds the dataset and trains on the train split only, so it
passes on a fresh clone without relying on a committed .pkl. Also verifies no
test rows leak into training and that a persisted model (if present) predicts the
real Phase 1-4 failure shapes correctly.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from ml.make_dataset import CATEGORIES, build_dataset
from ml.train import evaluate, split

_MODEL = Path(__file__).parent.parent / "ml" / "error_model.pkl"


@pytest.fixture(scope="module")
def dataset():
    return build_dataset()


def test_dataset_covers_all_six_categories(dataset) -> None:
    counts = dataset["label"].value_counts()
    assert set(counts.index) == set(CATEGORIES)
    assert counts.min() >= 40, "each category needs enough samples to be learnable"


def test_no_train_test_leakage(dataset) -> None:
    Xtr, Xte, _, _ = split(dataset)
    assert set(Xtr).isdisjoint(set(Xte)), "test rows leaked into the training split"


def test_heldout_accuracy_at_least_85pct(dataset) -> None:
    res = evaluate(dataset)
    assert res["accuracy"] >= 0.85, (
        f"held-out accuracy {res['accuracy']:.3f} < 0.85\n{res['report']}"
    )


@pytest.mark.skipif(not _MODEL.exists(), reason="run `python ml/train.py` to build error_model.pkl")
def test_persisted_model_classifies_real_failures() -> None:
    import joblib  # noqa: PLC0415

    clf = joblib.load(_MODEL)
    cases = {
        "ValueError: could not convert string to float: 'N/A'": "data_quality",
        "psycopg2.OperationalError: could not connect to server: Connection refused": "connection_error",
        "psycopg2.errors.NotNullViolation: null value in column \"tracking_id\" violates not-null constraint": "null_violation",
        "psycopg2.OperationalError: FATAL: password authentication failed for user \"tenant_admin\"": "auth_failure",
        "psycopg2.errors.QueryCanceled: canceling statement due to statement timeout": "timeout",
        "KeyError: \"['e-mail'] not found in axis\"": "schema_mismatch",
    }
    preds = clf.predict(list(cases.keys()))
    correct = sum(p == exp for p, exp in zip(preds, cases.values()))
    assert correct >= 5, f"model mislabeled real failures: {dict(zip(cases.values(), preds))}"
