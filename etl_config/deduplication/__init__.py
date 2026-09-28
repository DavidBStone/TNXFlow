"""Encounter policy validation and execution planning; no clinical data access."""

from .policy import resolve_policy
from .plan import RULE_VERSION, build_plan, resolve_execution

__all__ = ["RULE_VERSION", "resolve_policy", "build_plan", "resolve_execution"]
