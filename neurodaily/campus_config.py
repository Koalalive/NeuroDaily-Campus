"""Adapt desktop research settings to a private campus workspace."""

from copy import deepcopy
from functools import lru_cache

from .config import Config, DEFAULT_CONFIG, OPTIONAL_SOURCES
from .presets import research_presets
from .profile_exchange import export_profile
from .schema import validate
from .security import validate_http_url
from .sources import registry_for


@lru_cache(maxsize=1)
def _source_definitions() -> dict:
    definitions = {**DEFAULT_CONFIG().sources, **OPTIONAL_SOURCES}
    for preset in research_presets():
        for name, source in preset["config"]["sources"].items():
            definitions.setdefault(name, source)
    return definitions


def _explicit_sources(sources: dict) -> dict:
    # Missing built-in adapters otherwise default to enabled at fetch time.
    # Keep unlisted sources available in settings without querying them.
    return {name: sources[name] if name in sources else {**deepcopy(options), "enabled": False}
            for name, options in _source_definitions().items()}


def workspace_config(settings, preset: dict) -> dict:
    """Return exactly the settings that the campus job will use."""
    config = DEFAULT_CONFIG().to_dict()
    config.update(deepcopy(preset))
    if settings.configuration:
        config.update(deepcopy(settings.configuration))
        if "sources" in settings.configuration:
            config["sources"] = _explicit_sources(config["sources"])
    else:
        if settings.keywords:
            config["global_keywords"] = settings.keywords
        if settings.query:
            config["search"]["query"] = settings.query
    config["sources"] = {**deepcopy(OPTIONAL_SOURCES), **config["sources"]}
    config["output"] = {**config["output"], "dir": "", "filename_format": "", "open_on_finish": False,
                        "report_language": settings.language}
    config["output"].setdefault("geo_enabled", True)
    config["scheduled"] = {**settings.scheduled.model_dump(),
                           "on_this_day": config["scheduled"].get("on_this_day", {})}
    return config


def clean_configuration(draft: dict) -> dict:
    """Accept research options without opening host-level settings to browsers."""
    errors = validate(draft)
    if errors:
        raise ValueError("；".join(errors[:4]))
    definitions = _source_definitions()
    sources = draft.get("sources", {})
    if unsupported := set(sources) - definitions.keys():
        raise ValueError("校园版暂未接入这些数据源：" + "、".join(sorted(unsupported)))
    clean = export_profile(Config.from_dict(draft))["config"]
    clean_sources = {}
    for name, options in sources.items():
        # Endpoints and adapter definitions come from the installed presets.
        baseline = deepcopy(definitions[name])
        for key in ("enabled", "max_results", "lookback_days", "query", "filter_keywords"):
            if key in options:
                baseline[key] = deepcopy(options[key])
        if name == "policy":
            kinds = clean["sources"].get(name, {}).get("feed_kinds", {})
            baseline["feed_kinds"] = {url: kinds[url] for url in clean["policy_feeds"] if url in kinds}
        clean_sources[name] = baseline
    clean["sources"] = _explicit_sources(clean_sources)
    require_discovery_source(Config.from_dict(clean))
    for url in draft.get("policy_feeds", []):
        validate_http_url(url, allow_private=False, resolve=False)
    for journal in draft.get("journals", []):
        if journal.get("rss"):
            validate_http_url(journal["rss"], allow_private=False, resolve=False)

    output = draft.get("output", {})
    for name in ("topic_map", "topic_ai_labels", "ai_summary", "geo_enabled"):
        if name in output and type(output[name]) is not bool:
            raise ValueError(f"output.{name} 必须为开关值。")
    if "topic_concurrency" in output:
        concurrency = output["topic_concurrency"]
        if type(concurrency) is not int or not 1 <= concurrency <= 4:
            raise ValueError("主题标签并发数应为 1–4 的整数。")
    clean["output"] = {key: output[key] for key in ("topic_map", "topic_ai_labels", "topic_concurrency",
                                                   "ai_summary", "geo_enabled")
                       if key in output}
    on_this_day = draft.get("scheduled", {}).get("on_this_day") or {}
    if not isinstance(on_this_day, dict):
        raise ValueError("需要有效的‘历史上的今天’设置。")
    clean["scheduled"] = {"on_this_day": {"enabled": on_this_day.get("enabled", True),
                                         "lang": on_this_day.get("lang", "zh"), "notify": False}}
    return clean


def require_discovery_source(config: Config) -> None:
    enabled = {name for name in registry_for(config) if config.source_opts(name).get("enabled", True) is not False}
    subscriptions = {"policy": bool(config.policy_feeds), "journal": any(journal.rss for journal in config.journals)}
    if any(subscriptions.get(name, True) for name in enabled):
        return
    if enabled & subscriptions.keys():
        raise ValueError("当前检索来源没有配置 RSS 订阅。请添加订阅地址或启用其他检索来源。")
    raise ValueError("请至少启用一个检索来源。Crossref 仅补充已检索论文的元数据。")
