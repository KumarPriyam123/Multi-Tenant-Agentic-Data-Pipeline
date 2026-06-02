"""Single entry-point for all LLM calls.

Selects provider (groq/openai) from LLM_PROVIDER env var.
No other module may import openai or groq directly.
Populated fully in Phase 6.
"""
from __future__ import annotations

import json
import os
from typing import Any


def chat(prompt: str, system: str = "") -> dict[str, Any]:
    """Call the configured LLM and return parsed JSON response."""
    provider = os.environ.get("LLM_PROVIDER", "groq").lower()
    if provider == "groq":
        return _call_groq(prompt, system)
    if provider == "openai":
        return _call_openai(prompt, system)
    raise ValueError(f"Unknown LLM_PROVIDER: {provider!r}")


def _call_groq(prompt: str, system: str) -> dict[str, Any]:
    raise NotImplementedError("Phase 6")


def _call_openai(prompt: str, system: str) -> dict[str, Any]:
    raise NotImplementedError("Phase 6")
