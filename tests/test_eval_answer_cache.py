"""Cached answer grades are reused only under the judge that gave them."""

from __future__ import annotations

import json

from actalux.eval import answer_quality, judge

QUERY = {"id": "q1", "query": "what did the board decide", "domain": "governance"}
CACHED_ANSWER = {"answer": "a", "found": 1, "verified": 1, "dropped": 0, "quotes": "[#q1] x"}


def _run(tmp_path, monkeypatch, judge_model: str, calls: list[str]):
    monkeypatch.setattr(answer_quality, "ANSWERS_PATH", tmp_path / "answers.json")
    monkeypatch.setattr(answer_quality, "ANSWER_JUDGMENTS_PATH", tmp_path / "judgments.json")
    monkeypatch.setattr(answer_quality, "load_queries", lambda: [QUERY])

    def fake_grade(query, answer, quotes, key, model, base_url):
        calls.append(model)
        return {"faithfulness": 3, "completeness": 2, "directness": 1}

    monkeypatch.setattr(judge, "grade_answer", fake_grade)
    return answer_quality.run(None, None, "k", "k", "m/summary", None, judge_model=judge_model)


def test_grade_is_reused_only_under_the_same_judge(tmp_path, monkeypatch):
    (tmp_path / "answers.json").write_text(json.dumps({"q1": {"m/summary": CACHED_ANSWER}}))
    # A grade cached before grades recorded their judge came from an unknown judge.
    (tmp_path / "judgments.json").write_text(
        json.dumps({"q1": {"m/summary": {"faithfulness": 0, "completeness": 0, "directness": 0}}})
    )
    calls: list[str] = []

    rows = _run(tmp_path, monkeypatch, "judge/a", calls)
    assert calls == ["judge/a"]  # the unlabeled grade was regraded, not reused
    assert rows[0].scores["faithfulness"] == 3

    _run(tmp_path, monkeypatch, "judge/a", calls)
    assert calls == ["judge/a"]  # same judge: cache hit

    _run(tmp_path, monkeypatch, "judge/b", calls)
    assert calls == ["judge/a", "judge/b"]  # new judge: regraded
