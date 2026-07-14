"""Provider-agnostic LLM client (architecture.md Appendix C).

This is the ONLY module in the project permitted to import `openai` or `groq`.
The provider is chosen at runtime by the LLM_PROVIDER env var ("groq" | "openai").
Imports are lazy (inside each branch) so neither SDK is required unless used.

The caller passes a system + user prompt and gets back the raw string content;
parsing/validation of that (untrusted) content happens downstream in the
diagnoser and validator — never here, and never via eval.
"""
from __future__ import annotations

import os


def chat(system: str, user: str, temperature: float = 0.2) -> str:
    """Send system+user messages to the configured provider; return raw text."""
    provider = os.environ.get("LLM_PROVIDER", "groq").lower()
    msgs = [
        {"role": "system", "content": system},
        {"role": "user", "content": user},
    ]
    if provider == "openai":
        return _chat_openai(msgs, temperature)
    if provider == "groq":
        return _chat_groq(msgs, temperature)
    raise ValueError(f"Unknown LLM_PROVIDER: {provider!r}")


def _chat_openai(msgs: list[dict[str, str]], temperature: float) -> str:
    from openai import OpenAI  # noqa: PLC0415

    client = OpenAI()  # OPENAI_API_KEY from env
    resp = client.chat.completions.create(
        model=os.environ.get("OPENAI_MODEL", "gpt-4o-mini"),
        messages=msgs,
        temperature=temperature,
        response_format={"type": "json_object"},
    )
    return resp.choices[0].message.content or ""


def _chat_groq(msgs: list[dict[str, str]], temperature: float) -> str:
    from groq import Groq  # noqa: PLC0415

    client = Groq()  # GROQ_API_KEY from env
    resp = client.chat.completions.create(
        model=os.environ.get("GROQ_MODEL", "llama-3.3-70b-versatile"),
        messages=msgs,
        temperature=temperature,
    )
    return resp.choices[0].message.content or ""
