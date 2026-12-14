"""Assertions shared by the simulated and live long-input assistant cases."""

import json
import re
from pathlib import Path

from neurodaily.config import Config, DEFAULT_CONFIG
from neurodaily.digest import _windows
from neurodaily.models import Item
from neurodaily.profile_exchange import FORMAT, VERSION, import_profile
from neurodaily.search import compile_scoped_search, compile_search


CASE_FILE = Path(__file__).with_name("fixtures") / "campus_assistant_long_inputs.json"


def load_cases():
    return json.loads(CASE_FILE.read_text(encoding="utf-8"))


def verify_download(case, document, *, previous=None):
    assert document["format"] == FORMAT and document["version"] == VERSION
    actual, _ = import_profile(document, DEFAULT_CONFIG())
    expected = Config.from_dict(case["reference"])
    assert actual.profile == case["title"], actual.profile
    actual_sources = {key for key, options in actual.sources.items() if options.get("enabled", True)}
    assert actual_sources == set(expected.sources), actual_sources

    if previous is not None:
        prior, _ = import_profile(previous, DEFAULT_CONFIG())
        for field in ("disciplines", "global_keywords", "search", "policy_feeds", "sources", "journals"):
            assert actual.to_dict()[field] == prior.to_dict()[field], f"Follow-up also changed {field}"
        expected.windows["manual_paper_hours"] = 96
    for mode in ("daily", "manual"):
        assert _windows(actual, mode) == _windows(expected, mode), (mode, actual.windows)

    assert set(actual.policy_feeds) == set(expected.policy_feeds), ("RSS", actual.policy_feeds)
    if expected.policy_feeds:
        kinds = actual.source_opts("policy").get("feed_kinds")
        assert kinds == expected.source_opts("policy")["feed_kinds"], ("RSS categories", kinds)
        assert not actual.search.get("query", "").strip(), ("Unexpected global query", actual.search)
    for field in ("authors", "journals", "rules"):
        assert set(actual.search.get(field, [])) == set(expected.search.get(field, [])), (field, actual.search)
    assert actual.search.get("journal_mode", "any") == expected.search.get("journal_mode", "any"), actual.search
    if expected.search.get("authors"):
        assert actual.search["author_mode"] == expected.search["author_mode"], actual.search
    if expected.search.get("sets"):
        assert {key.lstrip("#") for key in actual.search.get("sets", {})} == set(expected.search["sets"]), actual.search
    actual_journals = {journal.name: journal for journal in actual.journals}
    assert set(actual_journals) == {journal.name for journal in expected.journals}, set(actual_journals)
    for journal in expected.journals:
        assert set(actual_journals[journal.name].tags) == set(journal.tags)
        assert actual_journals[journal.name].impact_factor is None
    words = " ".join(actual.all_keywords())
    assert re.search(r"[\u4e00-\u9fff]", words) and re.search(r"[A-Za-z]", words), words

    plan = compile_search(actual.search, actual.journals)
    assert plan.date_range is None
    scoped = compile_scoped_search(actual.search)
    for row in case["samples"]:
        item = Item(title=row["title"], kind=row["kind"], authors=row.get("authors", []),
                    summary="Unrelated background.",
                    extra={"keywords": ["fixture"], "journal": row.get("journal", "")})
        active = plan if item.kind == "paper" else scoped[item.kind]
        assert active.match(item).status == row["status"], (row["title"], active.match(item).status, active.expression)
        if "preferred" in row:
            assert active.preferred_journal(item) == row["preferred"], row["title"]
    return actual
