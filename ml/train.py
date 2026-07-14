"""Train TF-IDF + LogisticRegression error classifier (architecture.md §6.5.3).

Reusable pieces (`build_pipeline`, `evaluate`) are imported by tests so the exact
same pipeline + split is used everywhere and no test rows leak into training.

Artifacts written by `main()`:
  ml/error_model.pkl               — the fitted pipeline
  artifacts/classification_report.txt
  artifacts/confusion_matrix.csv   — rows=true, cols=pred, header=labels
  artifacts/confusion_matrix.png   — only if matplotlib is available

Usage:
    python ml/make_dataset.py && python ml/train.py
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, confusion_matrix
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline

_ROOT = Path(__file__).parent.parent
_DATASET = Path(__file__).parent / "error_dataset.csv"
_MODEL = Path(__file__).parent / "error_model.pkl"
_ARTIFACTS = _ROOT / "artifacts"

RANDOM_STATE = 42
TEST_SIZE = 0.2


def build_pipeline() -> Pipeline:
    return Pipeline(
        [
            ("tfidf", TfidfVectorizer(max_features=5000, ngram_range=(1, 2))),
            ("lr", LogisticRegression(max_iter=1000, class_weight="balanced")),
        ]
    )


def split(df: pd.DataFrame) -> tuple[list[str], list[str], list[str], list[str]]:
    """Stratified, deterministic train/test split (shared by train + test)."""
    return train_test_split(
        df["text"].tolist(),
        df["label"].tolist(),
        test_size=TEST_SIZE,
        stratify=df["label"].tolist(),
        random_state=RANDOM_STATE,
    )


def evaluate(df: pd.DataFrame) -> dict[str, Any]:
    """Fit on the train split ONLY, evaluate on the held-out test split."""
    Xtr, Xte, ytr, yte = split(df)
    clf = build_pipeline()
    clf.fit(Xtr, ytr)
    pred = clf.predict(Xte)
    labels = sorted(set(df["label"]))
    return {
        "model": clf,
        "accuracy": accuracy_score(yte, pred),
        "report": classification_report(yte, pred, zero_division=0),
        "cm": confusion_matrix(yte, pred, labels=labels),
        "labels": labels,
        "n_train": len(Xtr),
        "n_test": len(Xte),
    }


def _load_dataset() -> pd.DataFrame:
    if not _DATASET.exists():
        from ml.make_dataset import build_dataset  # noqa: PLC0415

        return build_dataset()
    return pd.read_csv(_DATASET)


def main() -> None:
    df = _load_dataset()
    res = evaluate(df)
    _ARTIFACTS.mkdir(exist_ok=True)

    print(f"Dataset: {len(df)} rows | train={res['n_train']} test={res['n_test']}")
    print(f"\nHeld-out accuracy: {res['accuracy']:.3f}\n")
    print(res["report"])

    (_ARTIFACTS / "classification_report.txt").write_text(
        f"Held-out accuracy: {res['accuracy']:.4f}\n\n{res['report']}", encoding="utf-8"
    )

    cm_df = pd.DataFrame(res["cm"], index=res["labels"], columns=res["labels"])
    cm_df.to_csv(_ARTIFACTS / "confusion_matrix.csv")
    print("\nConfusion matrix (rows=true, cols=pred):")
    print(cm_df.to_string())

    try:  # optional PNG if matplotlib is installed
        import matplotlib  # noqa: PLC0415

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt  # noqa: PLC0415
        from sklearn.metrics import ConfusionMatrixDisplay  # noqa: PLC0415

        disp = ConfusionMatrixDisplay(res["cm"], display_labels=res["labels"])
        disp.plot(xticks_rotation=45, cmap="Blues", colorbar=False)
        plt.tight_layout()
        plt.savefig(_ARTIFACTS / "confusion_matrix.png", dpi=120)
        print(f"Saved {_ARTIFACTS / 'confusion_matrix.png'}")
    except Exception:
        print("(matplotlib not installed - PNG skipped, CSV saved)")

    # Refit on ALL data for the shipped model (test already proved the accuracy).
    final = build_pipeline().fit(df["text"].tolist(), df["label"].tolist())
    joblib.dump(final, _MODEL)
    print(f"\nSaved model -> {_MODEL}")


if __name__ == "__main__":
    main()
