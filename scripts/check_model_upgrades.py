"""Report Claude models in model_settings.toml that have a newer release in the same tier.

Today the only Claude model Actalux calls is the offline answer-eval judge, but every
``anthropic/claude-<tier>-<version>`` value in the file is checked, so a Claude model added
later is covered too. A newer release is proposed only within its tier (Sonnet to Sonnet), and
versions compare numerically (5.10 > 5.9). ``:batch`` variants and ``~...-latest`` aliases are
never proposed.

This only reports. Switching the eval judge makes new grades incomparable with old ones
(eval/README.md), so the switch is a deliberate edit to model_settings.toml followed by a
fresh baseline run of scripts/eval_answers.py. The weekly ``model-upgrades`` workflow posts
the report as a GitHub issue.

Usage:
    uv run python scripts/check_model_upgrades.py

Prints a Markdown list of upgrades, or nothing when every Claude model is current.
"""

from __future__ import annotations

import re
import sys
import tomllib
from collections.abc import Iterable, Iterator
from pathlib import Path

import httpx

CATALOG_URL = "https://openrouter.ai/api/v1/models"
SETTINGS = Path(__file__).resolve().parents[1] / "src" / "actalux" / "model_settings.toml"

_CLAUDE_SLUG = re.compile(r"^anthropic/claude-(?P<tier>[a-z]+)-(?P<version>\d+(?:\.\d+)*)$")


def parse_claude(slug: str) -> tuple[str, tuple[int, ...]] | None:
    """``("sonnet", (5, 5))`` for ``anthropic/claude-sonnet-5.5``; None for anything else."""
    match = _CLAUDE_SLUG.match(slug)
    if not match:
        return None
    return match["tier"], tuple(int(part) for part in match["version"].split("."))


def claude_settings(settings: dict, prefix: str = "") -> Iterator[tuple[str, str]]:
    """``(dotted key, slug)`` for every Claude model value in the parsed settings."""
    for key, value in settings.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            yield from claude_settings(value, f"{name}.")
        elif isinstance(value, str) and parse_claude(value):
            yield name, value


def find_upgrades(
    settings: Iterable[tuple[str, str]], catalog_ids: Iterable[str]
) -> list[tuple[str, str, str]]:
    """``(key, current slug, newer slug)`` for each setting the catalog has superseded."""
    newest: dict[str, tuple[tuple[int, ...], str]] = {}
    for slug in catalog_ids:
        parsed = parse_claude(slug)
        if parsed and (parsed[0] not in newest or parsed[1] > newest[parsed[0]][0]):
            newest[parsed[0]] = (parsed[1], slug)
    upgrades = []
    for key, slug in settings:
        tier, version = parse_claude(slug)
        if tier in newest and newest[tier][0] > version:
            upgrades.append((key, slug, newest[tier][1]))
    return upgrades


def main() -> int:
    settings = tomllib.loads(SETTINGS.read_text(encoding="utf-8"))
    response = httpx.get(CATALOG_URL, timeout=30)
    response.raise_for_status()
    catalog_ids = [model["id"] for model in response.json()["data"]]
    for key, old, new in find_upgrades(claude_settings(settings), catalog_ids):
        print(f"- `{key}`: `{old}` → `{new}`")
    return 0


if __name__ == "__main__":
    sys.exit(main())
