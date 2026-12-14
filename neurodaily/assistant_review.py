"""Compare and sample assistant proposals independently of model explanations."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from time import monotonic

from .config import Config
from .digest import _filter_by_windows, _windows
from .models import Item
from .optimization_evidence import (
    _FAILED, _capture_identities, _changed_sources, _enabled, _fetch, _replay, _source_jobs,
)
from .sources.http import source_request_deadline
from .search import compile_search


_TRIAL_SOURCES = ("pubmed", "trials", "europe_pmc", "arxiv", "biorxiv", "openalex")
_TRIAL_UNAVAILABLE = _FAILED | {"unavailable", "not_queried"}
_TRIAL_HOURS = 7 * 24
_WINDOW_SOURCES = {
    "paper": ("pubmed", "europe_pmc", "arxiv", "biorxiv", "openalex", "journal"),
    "trial": ("trials",),
    "conference": ("conferences",),
    "news": ("google_news_zh", "gdelt", "nih_brain"),
    "policy": ("policy",),
    "drug": ("fda_drugs",),
    "device": ("fda_devices",),
}


def review_changes(before: dict, after: dict) -> dict:
    """Build an exact, section-level diff of two portable research configurations."""
    old = before.get("config", {})
    new = after["config"]
    rows = []

    def add(key, label, previous, replacement, reason):
        if previous != replacement:
            rows.append({"id": key, "label": label, "before": previous, "after": replacement,
                         "warning": reason})

    add("profile", "配置名称", old.get("profile"), new.get("profile"), "")
    for key, label, warning in (
        ("disciplines", "学科与主题范围", "学科范围变化"),
        ("global_keywords", "全局关键词", "关键词变化可能新增命中或漏检"),
        ("search", "布尔检索式、作者及排除条件", "高级检索逻辑变化"),
        ("journals", "期刊范围及订阅", "期刊范围或订阅地址变化"),
        ("policy_feeds", "政策与资讯订阅地址", "订阅地址变化"),
    ):
        add(key, label, old.get(key), new.get(key), warning)

    previous_windows, new_windows = old.get("windows", {}), new.get("windows", {})
    expanded = any(isinstance(value, (int, float))
                   and value > (previous_windows.get(key) or 0) for key, value in new_windows.items())
    add("windows", "检索时间窗", previous_windows, new_windows, "检索时间窗扩大" if expanded else "检索时间窗变化")
    previous_sources, new_sources = old.get("sources", {}), new.get("sources", {})
    for key in sorted(previous_sources.keys() | new_sources.keys()):
        previous = previous_sources.get(key) or {"enabled": False}
        replacement = new_sources.get(key) or {"enabled": False}
        if previous.get("enabled", True) is False and replacement.get("enabled", True) is False:
            continue
        active = previous.get("enabled", True) is not False
        enabled = replacement.get("enabled", True) is not False
        warning = "启用检索来源" if enabled and not active else "停用检索来源" if active and not enabled else "来源检索参数变化"
        add("sources." + key, f"检索来源 · {key}", previous, replacement, warning)
    return {"changes": rows, "required": [row["id"] for row in rows if row["warning"]]}


def compare_trial(before: Config, after: Config, end: date | datetime) -> dict:
    """Capture a common sample, then apply each side's actual retrieval windows."""
    as_of = end if isinstance(end, datetime) else datetime.combine(end, time.max)
    start = (as_of - timedelta(hours=_TRIAL_HOURS)).date().isoformat()
    end = as_of.date().isoformat()
    affected = _changed_sources(before, after)
    limited_window = False
    for mode in ("manual", "daily"):
        old_windows, new_windows = (_windows(config, mode)[0] for config in (before, after))
        for kind, names in _WINDOW_SOURCES.items():
            if old_windows[kind] == new_windows[kind]:
                continue
            enabled = {name for name in names if _enabled(before, name) or _enabled(after, name)}
            affected.update(enabled)
            if enabled and max(old_windows[kind], new_windows[kind]) > _TRIAL_HOURS:
                limited_window = True
    safe = [name for name in _TRIAL_SOURCES if name in affected
            and all(before.source_opts(name).get(field) == after.source_opts(name).get(field)
                    for field in ("url", "type", "map", "items_path"))]
    selected = safe[:3]
    skipped = sorted(affected - set(selected))
    captures = ({}, {})
    diagnostics = {}
    deadline = monotonic() + 20

    def fetch(task):
        side, config, name = task
        if not _enabled(config, name):
            return side, name, [], "disabled"
        with source_request_deadline(deadline):
            rows, health = _fetch(config, name, start, end)
        return side, name, rows, health["status"]

    if selected:
        with ThreadPoolExecutor(max_workers=4) as pool:
            tasks = [(side, config, name) for name in selected for side, config in enumerate((before, after))]
            for side, name, rows, status in _source_jobs(pool, fetch, tasks):
                captures[side][name] = {"configured": rows}
                diagnostics.setdefault(name, {})[("baseline", "candidate")[side]] = status

    comparable = [name for name in selected
                  if not _TRIAL_UNAVAILABLE.intersection(diagnostics[name].values())]
    pairs = tuple({name: captures[side][name] for name in comparable} for side in (0, 1))
    identities = _capture_identities({name: {"configured": [
        *pairs[0][name]["configured"], *pairs[1][name]["configured"],
    ]} for name in comparable})
    def scoped_compare(mode):
        def replay(config, sources):
            hours, other = _windows(config, mode)
            limits = {kind: min(value, _TRIAL_HOURS) for kind, value in hours.items()}
            # A paper date condition overrides the ordinary paper lookback.
            if compile_search(config.search, config.journals).date_range:
                limits["paper"] = _TRIAL_HOURS
            bounded = {
                name: {"configured": [item.to_dict() for item in _filter_by_windows(
                    [Item(**row) for row in rows["configured"]],
                    limits, min(other, _TRIAL_HOURS), as_of=as_of,
                )]} for name, rows in sources.items()
            }
            return _replay(config, bounded, start, end, identities=identities)[0]

        old, new = [replay(config, pair) for config, pair in zip((before, after), pairs)]
        gained, lost = new.keys() - old.keys(), old.keys() - new.keys()
        return {
            "before": len(old), "after": len(new), "added": len(gained), "removed": len(lost),
            "added_examples": [new[key].title[:300] for key in sorted(gained)[:4]],
            "removed_examples": [old[key].title[:300] for key in sorted(lost)[:4]],
        }

    daily = scoped_compare("daily") if _windows(before, "daily") != _windows(after, "daily") else None
    return {
        "window": [start, end], "sources": diagnostics, "unsampled": skipped,
        "incomplete": not comparable or bool(skipped) or len(comparable) != len(selected) or limited_window,
        "limited_window": limited_window, "daily": daily, **scoped_compare("manual"),
    }
