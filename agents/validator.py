"""Validates proposed config patches before any application.

Two-step: JSON-Schema check, then sandbox dry-run.
Populated fully in Phase 6.
"""
from __future__ import annotations
