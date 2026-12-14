"""Build a five-part research profile using the campus adapters and presets."""

from copy import deepcopy
import json
import re
from urllib.parse import urlsplit

from .campus_config import _source_definitions
from .config import Config, Journal
from .presets import research_presets


_BASE_SOURCES = {
    "pubmed": 40, "europe_pmc": 40, "openalex": 40, "trials": 30, "google_news_zh": 30,
    "gdelt": 30, "policy": 50, "fda_drugs": 12, "fda_devices": 12, "conferences": 40,
}
_PRESET_SOURCES = {
    "oncology": ("oncology_regulatory",),
    "critical-care": ("critical_care_regulatory",),
}
_PRESET_TERMS = {
    "neuro": r"神经|脑科学|脑机接口|脑电|脑卒中|neuroscien|neurobiolog|brain.computer interface|neuroimaging|neurodegenerat|neurorehab",
    "oncology": r"肿瘤|癌|白血病|\boncolog|\bcancer\b|\btumou?r\b|\bleuk(ae|e)mia\b",
    "critical-care": r"重症|危重症|急性呼吸窘迫|脓毒症|\bcritical care\b|\bicu\b|\bsepsis\b",
}
_NEUROENGINEERING = r"脑机接口|神经工程|神经康复|脑卒中|brain.computer interface|\bbci\b|neuroengineering|neurorehab|post.stroke"
_CARDIOLOGY = r"心血管|心脏|房颤|心律|心衰|心肌|cardiolog|cardiovascular|atrial fibrillation|heart failure|arrhythmia|cardiomyopath"
_NEUROSCIENCE_JOURNAL = Journal("Nature Neuroscience", "https://www.nature.com/neuro/",
                               "https://www.nature.com/neuro.rss", "neuroscience",
                               aliases=["Nat Neurosci"], issns=["1097-6256", "1546-1726"])
_NEUROENGINEERING_JOURNALS = (
    Journal("Journal of Neural Engineering", "https://iopscience.iop.org/journal/1741-2552",
            category="neuroengineering", aliases=["J Neural Eng"], issns=["1741-2552", "1741-2560"]),
    Journal("IEEE Transactions on Neural Systems and Rehabilitation Engineering",
            "https://ieeexplore.ieee.org/xpl/RecentIssue.jsp?punumber=7333",
            category="neuroengineering", aliases=["IEEE Trans Neural Syst Rehabil Eng", "TNSRE"],
            issns=["1534-4320", "1558-0210"]),
    Journal("Journal of NeuroEngineering and Rehabilitation", "https://link.springer.com/journal/12984",
            category="neuroengineering", aliases=["J Neuroeng Rehabil", "JNER"], issns=["1743-0003"]),
    Journal("JAMA Neurology", "https://jamanetwork.com/journals/jamaneurology/",
            category="clinical_neuro", aliases=["JAMA Neurol"]),
)
_CARDIOLOGY_JOURNALS = (
    Journal("Heart Rhythm", "https://www.heartrhythmjournal.com/", category="cardiology"),
    Journal("Europace", "https://academic.oup.com/europace", category="cardiology", aliases=["EP Europace"]),
    Journal("Circulation", "https://www.ahajournals.org/journal/circ", category="cardiology"),
    Journal("European Heart Journal", "https://academic.oup.com/eurheartj", category="cardiology",
            aliases=["Eur Heart J"]),
    Journal("Journal of the American College of Cardiology", "https://www.jacc.org/journal/jacc",
            category="cardiology", aliases=["J Am Coll Cardiol", "JACC"]),
    Journal("JAMA Cardiology", "https://jamanetwork.com/journals/jamacardiology/",
            category="cardiology", aliases=["JAMA Cardiol"]),
)

# Feed URLs come from the publishers' public RSS directories. Each subscription
# passes through the existing feed adapter and the profile's per-kind rules.
_NSF_NEWS = "https://www.nsf.gov/rss/rss_www_news.xml"
_NCI_NEWS = "https://www.cancer.gov/publishedcontent/rss/syndication/rss/ncinewsreleases.rss"
_NCI_CURRENTS = "https://www.cancer.gov/publishedcontent/rss/news-events/cancer-currents-blog.rss"
_AHA_NEWS = "https://newsroom.heart.org/cats/heart_news.xml"
_AHA_STROKE = "https://newsroom.heart.org/cats/stroke_news.xml"
_NATURE_BCI = "https://www.nature.com/subjects/brain-machine-interface.rss"
_MIT_NEURO = "https://news.mit.edu/rss/topic/neuroscience-neurology-and-cognitive-sciences"
_MIT_CANCER = "https://news.mit.edu/rss/topic/cancer-research"
_MIT_HEALTH = "https://news.mit.edu/rss/topic/health-sciences-and-technology"
_MIT_AI = "https://news.mit.edu/topic/mitartificial-intelligence2-rss.xml"
_MIT_MATERIALS = "https://news.mit.edu/rss/topic/materials-science-and-engineering"
_NEWS_LABELS = {
    _NSF_NEWS: "NSF 研究新闻", _AHA_STROKE: "美国心脏协会 Stroke News",
    _NCI_NEWS: "NCI 新闻发布", _NCI_CURRENTS: "NCI Cancer Currents", _AHA_NEWS: "美国心脏协会 Heart News",
    _MIT_NEURO: "MIT 神经科学新闻", _MIT_CANCER: "MIT 癌症研究新闻", _MIT_HEALTH: "MIT 健康科学新闻",
    _MIT_AI: "MIT 人工智能新闻", _MIT_MATERIALS: "MIT 材料科学新闻",
    "https://www.science.org/rss/news_current.xml": "Science News",
}
_NEWS_SOURCES = {
    "google_news_zh": "Google 中文新闻", "gdelt": "GDELT 全球新闻",
    "nih_brain": "NIH BRAIN Initiative", "nci_cancer_currents": "NCI Cancer Currents",
    "critical_care_news": "NIH 重症医学新闻",
}


def source_overview(config):
    sources = config.get("sources", {})
    news = [label for key, label in _NEWS_SOURCES.items() if sources.get(key, {}).get("enabled") is True]
    policy = sources.get("policy", {})
    if policy.get("enabled") is True:
        kinds = policy.get("feed_kinds", {})
        news.extend(_NEWS_LABELS.get(url) or urlsplit(url).netloc for url in config.get("policy_feeds", ())
                    if kinds.get(url, "news") == "news")
    return {"journals": [row["name"] for row in config.get("journals", ())],
            "news": list(dict.fromkeys(label for label in news if label))}


def complete_profile(config: Config, excluded=frozenset()) -> None:
    """Fill missing sections on a new assistant profile before it is checked."""
    presets = {row["config"]["profile"]: row["config"] for row in research_presets()}
    definitions = _source_definitions()
    topic = " ".join((config.profile, *(row.name for row in config.active_disciplines()), *config.all_keywords()))
    group_hint = (config.source_opts("conferences").get("query") or config.profile).strip().casefold()
    groups = [key for key, pattern in _PRESET_TERMS.items() if key == group_hint or re.search(pattern, topic, re.I)]
    group = groups[0] if len(groups) == 1 else None
    neuro = "neuro" in groups
    neuroengineering = neuro and re.search(_NEUROENGINEERING, topic, re.I) is not None
    cardio = bool(re.search(_CARDIOLOGY, topic, re.I))
    ai = re.search(r"人工智能|机器学习|深度学习|\bartificial intelligence\b|\bmachine learning\b", topic, re.I)
    materials = re.search(r"材料科学|半导体|电池|\bmaterials science\b|\bbatter(?:y|ies)\b|\bsemiconductor", topic, re.I)
    terms = list(dict.fromkeys(
        " ".join(value.replace('"', " ").replace("\\", " ").split())
        for value in [*config.global_keywords, *config.all_keywords()]
        if value.strip() and len(value) <= 100
    ))
    terms = [term for term in terms if any(character.isalnum() for character in term)][:12]
    if not terms:
        raise ValueError("请至少提供一个明确的主题检索词，以便补齐五类来源的检索条件")
    config.global_keywords = list(dict.fromkeys([*config.global_keywords, *terms]))
    literals = [json.dumps(term, ensure_ascii=False) for term in terms]
    topic_query = " OR ".join(f"TS={literal}" for literal in literals)
    if not config.search.get("query", "").strip():
        config.search["query"] = topic_query
    rules = config.search.setdefault("rules", {})
    for kind in ("trial", "news", "policy"):
        if not rules.get(kind, "").strip():
            rules[kind] = topic_query

    limits = dict(_BASE_SOURCES)
    if neuro or ai or materials or config.all_arxiv_cats():
        limits["arxiv"] = 30
    if groups or any(d.bio_cats for d in config.active_disciplines()):
        limits["biorxiv"] = 30
    for name, limit in limits.items():
        options = config.sources.setdefault(name, {})
        options["enabled"] = True
        options.setdefault("lookback_days", 2)
        if not options.get("max_results"):
            options["max_results"] = limit
    for matched in groups:
        for name in _PRESET_SOURCES.get(matched, ()):
            configured = config.sources.get(name, {})
            config.sources[name] = {**deepcopy(definitions[name]), **configured, "enabled": True}

    news = config.sources["google_news_zh"]
    if not news.get("query", "").strip():
        news["query"] = " OR ".join(literals)
    if not config.sources["openalex"].get("query", "").strip():
        config.sources["openalex"]["query"] = " OR ".join(literals[:8])
    if not config.sources["gdelt"].get("query", "").strip():
        news_terms = list(literals[:8])
        while len(" OR ".join(news_terms)) > 240:
            news_terms.pop()
        gdelt_query = " OR ".join(news_terms)
        config.sources["gdelt"]["query"] = f"({gdelt_query})" if len(news_terms) > 1 else gdelt_query
    for name in ("fda_drugs", "fda_devices"):
        if not config.sources[name].get("filter_keywords"):
            config.sources[name]["filter_keywords"] = terms
    conferences = config.sources["conferences"]
    if group is None:
        if not conferences.get("filter_keywords"):
            conferences["filter_keywords"] = terms
    else:
        conferences["query"] = group

    if "journal" not in excluded and "kind:paper" not in excluded:
        curated = [Journal.from_dict(row) for matched in groups for row in presets[matched].get("journals", [])]
        if neuro:
            curated[:0] = [deepcopy(_NEUROSCIENCE_JOURNAL)]
        if neuroengineering:
            curated[:0] = deepcopy(_NEUROENGINEERING_JOURNALS)
        if cardio:
            curated[:0] = deepcopy(_CARDIOLOGY_JOURNALS)
        configured = {journal.name.strip().casefold(): journal for journal in config.journals if journal.name.strip()}
        for journal in curated:
            key = journal.name.casefold()
            configured.setdefault(key, journal)
            current = configured[key]
            current.url = current.url or journal.url
            current.rss = current.rss or journal.rss
            current.aliases = list(dict.fromkeys([*current.aliases, *journal.aliases]))
            current.issns = list(dict.fromkeys([*current.issns, *journal.issns]))
        config.journals = list(configured.values())
        if not config.journals:
            raise ValueError("请为当前研究方向填写代表性专业期刊的准确刊名，未知的 RSS、链接和指标留空")
        if "journal_mode" not in config.search:
            config.search["journal_mode"] = "prefer"
            config.search["journals"] = [journal.name for journal in config.journals[:100]]
    if any(journal.rss for journal in config.journals):
        journal = config.sources.setdefault("journal", {})
        journal["enabled"] = True
        journal.setdefault("lookback_days", 2)
        if not journal.get("max_results"):
            journal["max_results"] = 30

    feeds = {_NSF_NEWS: "news"}
    if neuro:
        feeds[_MIT_NEURO] = "news"
    if neuroengineering:
        feeds.update({_AHA_STROKE: "news", _NATURE_BCI: "paper"})
    if "oncology" in groups:
        feeds.update({_NCI_NEWS: "news", _NCI_CURRENTS: "news", _MIT_CANCER: "news"})
    if "critical-care" in groups or cardio:
        feeds[_MIT_HEALTH] = "news"
    if cardio:
        feeds[_AHA_NEWS] = "news"
    if ai:
        feeds[_MIT_AI] = "news"
    if materials:
        feeds[_MIT_MATERIALS] = "news"
    curated_feeds = presets["neuro"]["sources"]["policy"]["feed_kinds"]
    journal_feeds = {journal.rss for journal in config.journals if journal.rss}
    feeds.update({url: kind for url, kind in curated_feeds.items()
                  if (neuro or kind in {"news", "policy"}) and url not in journal_feeds})
    policy = config.sources["policy"]
    feeds.update({url: policy.get("feed_kinds", {}).get(url, feeds.get(url, "news"))
                  for url in config.policy_feeds})
    excluded_kinds = {name.removeprefix("kind:") for name in excluded if name.startswith("kind:")}
    disabled = set(excluded) & definitions.keys()
    if "news" in excluded_kinds:
        disabled.update(_NEWS_SOURCES)
    if "paper" in excluded_kinds:
        disabled.update(("pubmed", "europe_pmc", "openalex", "journal", "arxiv", "biorxiv"))
    if "funding" in excluded_kinds:
        disabled.update(("fda_drugs", "fda_devices"))
    for name in disabled:
        config.sources.setdefault(name, {})["enabled"] = False
    config.policy_feeds = [url for url, kind in feeds.items() if kind not in excluded_kinds and "policy" not in disabled]
    policy["feed_kinds"] = {url: feeds[url] for url in config.policy_feeds}
