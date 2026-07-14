"""Train the TF-IDF + LogisticRegression error classifier (architecture.md §6.5.3).

- Stratified train/test split (TEST_SIZE / RANDOM_STATE are shared with the test
  so the held-out evaluation uses the exact rows never seen in training).
- Fits ONLY on the train split (no leakage), prints classification_report,
  saves a confusion matrix + report as artifacts, and dumps the model.

Artifacts (gitignored):
  artifacts/classification_report.txt
  artifacts/confusion_matrix.csv

Model:
  ml/error_model.pkl

Usage:
    python ml/make_dataset.py && python ml/train.py
"""
from __future__ import annotations

from pathlib import Path

import joblib
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, confusion_matrix
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline

# Shared split contract — test_classifier.py imports these to rebuild the SAME
# held-out split, guaranteeing it evaluates on rows the model never trained on.
TEST_SIZE = 0.2
RANDOM_STATE = 42

_ML_DIR = Path(__file__).parent
_DATASET = _ML_DIR / "error_dataset.csv"
_MODEL = _ML_DIR / "error_model.pkl"
_ARTIFACTS = _ML_DIR.parent / "artifacts"


def load_dataset(path: Path = _DATASET) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"{path} missing — run: python ml/make_dataset.py")
    return pd.read_csv(path)


def split(df: pd.DataFrame):
    return train_test_split(
        df["text"], df["label"],
        test_size=TEST_SIZE, stratify=df["label"], random_state=RANDOM_STATE,
    )


def build_pipeline() -> Pipeline:
    return Pipeline([
        ("tfidf", TfidfVectorizer(max_features=5000, ngram_range=(1, 2))),
        ("lr", LogisticRegression(max_iter=1000, class_weight="balanced")),
    ])


def main() -> None:
    df = load_dataset()
    print(f"Dataset: {len(df)} rows across {df['label'].nunique()} categories")

    X_tr, X_te, y_tr, y_te = split(df)
    clf = build_pipeline()
    clf.fit(X_tr, y_tr)

    y_pred = clf.predict(X_te)
    acc = accuracy_score(y_te, y_pred)
    report = classification_report(y_te, y_pred)
    labels = sorted(df["label"].unique())
    cm = confusion_matrix(y_te, y_pred, labels=labels)

    print(f"\nHeld-out accuracy: {acc:.4f}\n")
    print(report)

    _ARTIFACTS.mkdir(exist_ok=True)
    (_ARTIFACTS / "classification_report.txt").write_text(
        f"Held-out accuracy: {acc:.4f}\n\n{report}\n"
    )
    cm_df = pd.DataFrame(cm, index=labels, columns=labels)
    cm_df.to_csv(_ARTIFACTS / "confusion_matrix.csv")
    print(f"Artifacts -> {_ARTIFACTS}/classification_report.txt, confusion_matrix.csv")

    joblib.dump(clf, _MODEL)
    print(f"Model     -> {_MODEL}")

    if acc < 0.85:
        raise SystemExit(f"accuracy {acc:.4f} below 0.85 target")


if __name__ == "__main__":
    main()
