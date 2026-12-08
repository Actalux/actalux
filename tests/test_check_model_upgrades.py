"""Tests for the weekly Claude-upgrade report — pure functions, no network."""

from __future__ import annotations

import importlib.util
import tomllib
from pathlib import Path

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "check_model_upgrades.py"
_spec = importlib.util.spec_from_file_location("check_model_upgrades", _PATH)
cmu = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cmu)

CATALOG = [
    "anthropic/claude-sonnet-5.5",
    "anthropic/claude-sonnet-5.5:batch",
    "anthropic/claude-sonnet-4.6",
    "anthropic/claude-haiku-5.5",
    "~anthropic/claude-sonnet-latest",
    "openai/gpt-5-mini",
]


def test_nested_claude_settings_are_found_and_others_ignored():
    settings = {
        "llm": {"summary": "openai/gpt-5-mini", "eval_judge": "anthropic/claude-sonnet-4.6"}
    }
    assert list(cmu.claude_settings(settings)) == [
        ("llm.eval_judge", "anthropic/claude-sonnet-4.6")
    ]


def test_upgrade_is_proposed_within_the_tier_only():
    found = [("llm.eval_judge", "anthropic/claude-sonnet-4.6")]
    assert cmu.find_upgrades(found, CATALOG) == [
        ("llm.eval_judge", "anthropic/claude-sonnet-4.6", "anthropic/claude-sonnet-5.5")
    ]


def test_versions_compare_numerically():
    found = [("k", "anthropic/claude-opus-5.9")]
    assert cmu.find_upgrades(found, ["anthropic/claude-opus-5.10"])[0][2].endswith("5.10")


def test_current_settings_file_parses():
    # Every Claude value in the real file is a plain slug the checker understands.
    settings = tomllib.loads((_PATH.parents[1] / "src/actalux/model_settings.toml").read_text())
    assert all(cmu.parse_claude(slug) for _, slug in cmu.claude_settings(settings))
