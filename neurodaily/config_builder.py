"""Conversational builder for a brand-new NeuroDaily search config.

Collects scholars / fields / exclusions through dialogue, then generates a
portable profile with the two profile skills (topic first, scholar knowledge
merged into authors) and validates it with the app schema.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from threading import Lock

import httpx

from . import ai_summary, sjtu_model
from .config import Config, DEFAULT_CONFIG, config_lock_path, write_config
from .config_ops import profile_path
from .file_lock import file_lock
from .profile_exchange import MAX_BYTES, export_profile, import_profile
from .schema import validate

SKILL_SCHOLAR = Path.home() / "neurodaily-scholar-profile"
SKILL_TOPIC = Path.home() / "neurodaily-topic-profile"

_BUILDER_PROMPT = """You help a researcher create a brand-new NeuroDaily search profile.
Read the user's message together with the current spec. Extract only facts the user stated.
Return ONE JSON object: {"reply": str, "scholars": [str], "fields": [str], "exclude": [str], "journals": [str], "orcids": [str], "affiliations": [str], "remove": [str]}.
- remove: items the user asked to remove from the profile (a person, field or journal name).
- scholars: researcher / PI names the user wants to follow.
- fields: research topics, methods or domains they care about.
- exclude: anything they explicitly want to avoid.
- journals: journals they explicitly named.
- orcids: ORCID iDs the user gave (format 0000-0000-0000-0000), one per scholar where possible.
- affiliations: institutions / universities / labs the user named.
Keep values short (no sentences). Do not invent people or fields.
In reply, ask at most one short follow-up when "fields" is still empty; otherwise say what you recorded and that they can add more or generate the config.
Reply in the user's language.
"""

_AGENT_PROMPT = """You are NeuroDaily's search-configuration agent. The user wants a NeuroDaily search profile.
Use the tools to retrieve REAL data when helpful: search_works for field journals/topics, search_authors for people, web_search/fetch_url for conferences and dates. Never invent journals, people or dates.
When ready, reply in 1-3 sentences, then on a new line write exactly <<<SPEC>>> and then one JSON object:
{"scholars":[],"fields":[],"exclude":[],"journals":[],"orcids":[],"affiliations":[],"remove":[]}
Reflect the user's request and retrieved data. Use [] when empty. Output nothing after the JSON.
Use at most 3 tool calls total per request; prefer official sources; then finalize.
"""

_TOOL_DEFS = [
    {"type": "function", "function": {"name": "search_works",
        "description": "Search OpenAlex works for a topic; returns frequent journals and topics.",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}},
    {"type": "function", "function": {"name": "search_authors",
        "description": "Search OpenAlex authors by name (optional affiliation); returns candidates with topics.",
        "parameters": {"type": "object", "properties": {"name": {"type": "string"},
                                                       "affiliation": {"type": "string"}}, "required": ["name"]}}},
    {"type": "function", "function": {"name": "web_search",
        "description": "Search the web; returns titles and URLs.",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}},
    {"type": "function", "function": {"name": "fetch_url",
        "description": "Fetch a web page and return plain text (for dates, deadlines).",
        "parameters": {"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}}},
]

_ORCID_RE = re.compile(r"\d{4}-\d{4}-\d{4}-\d{3}[\dXx]")
_SPEC_KEYS = ("scholars", "fields", "exclude", "journals", "orcids", "affiliations", "remove")
_CLARIFY = "我没能可靠地理解这条信息，请再说一次（例如：学者 X，领域 Y，机构 Z 或 ORCID）。"


def _validate_spec(data) -> dict | None:
    if not isinstance(data, dict):
        return None
    result = {}
    for key in _SPEC_KEYS:
        value = data.get(key)
        if value is None:
            result[key] = []
        elif isinstance(value, list) and all(isinstance(item, (str, int, float)) for item in value):
            result[key] = _clean_list([str(item) for item in value])
        else:
            return None
    return result

_DOMAIN_FEEDS = {
    "neuroscience": [
        "https://www.nature.com/subjects/neuroscience.rss",
        "https://www.nature.com/nn.rss",
        "https://www.nature.com/npjmentalhealth.rss",
        "https://www.nature.com/natmentalhealth.rss",
        "https://www.science.org/rss/news_current.xml",
    ],
    "oncology": [
        "https://www.nature.com/subjects/cancer.rss",
        "https://www.nature.com/subjects/oncology.rss",
        "https://www.nature.com/nrc.rss",
        "https://www.nature.com/natcancer.rss",
        "https://www.cell.com/action/showFeed?type=etoc&feed=rss&jc=can",
    ],
    "psychiatry": [
        "https://www.nature.com/subjects/psychiatric-disorders.rss",
        "https://www.nature.com/subjects/neuroscience.rss",
        "https://www.nature.com/mp.rss",
        "https://www.nature.com/nm.rss",
        "https://www.nature.com/npjmentalhealth.rss",
        "https://www.nature.com/natmentalhealth.rss",
        "https://www.science.org/rss/news_current.xml",
        "https://www.psychiatryonline.org/action/showFeed?type=etoc&feed=rss&jc=ajp",
        "https://www.thelancet.com/rssfeed/lanpsy_current.xml",
        "https://www.fda.gov/about-fda/contact-fda/stay-informed/rss-feeds/press-releases/rss.xml",
    ],
    "forestry": [],
    "critical-care": ["https://news.mit.edu/rss/topic/health-sciences-and-technology"],
    "general": ["https://www.science.org/rss/news_current.xml"],
}
_SUB_FIELD_JOURNALS = [
    (["brain-computer", "bci", "脑机接口", "脑机"], [
        {"name": "Journal of Neural Engineering", "url": "", "rss": "", "category": "bci"},
        {"name": "IEEE Transactions on Neural Systems and Rehabilitation Engineering", "url": "", "rss": "", "category": "bci"},
        {"name": "IEEE Transactions on Biomedical Engineering", "url": "", "rss": "", "category": "bci"},
        {"name": "Brain-Computer Interfaces", "url": "", "rss": "", "category": "bci"},
    ]),
    (["neuromodulation", "神经调控", "deep brain stimulation", "脑深部刺激", "tms", "经颅磁"], [
        {"name": "Brain Stimulation", "url": "", "rss": "", "category": "neuromodulation"},
        {"name": "Neuromodulation", "url": "", "rss": "", "category": "neuromodulation"},
    ]),
    (["epilep", "癫痫", "seizure"], [
        {"name": "Epilepsia", "url": "", "rss": "", "category": "epilepsy"},
        {"name": "Epilepsy & Behavior", "url": "", "rss": "", "category": "epilepsy"},
        {"name": "Epilepsy Research", "url": "", "rss": "", "category": "epilepsy"},
        {"name": "Seizure", "url": "", "rss": "", "category": "epilepsy"},
    ]),
    (["sleep", "睡眠"], [
        {"name": "Sleep", "url": "", "rss": "", "category": "sleep"},
        {"name": "Journal of Sleep Research", "url": "", "rss": "", "category": "sleep"},
        {"name": "Sleep Medicine", "url": "", "rss": "", "category": "sleep"},
    ]),
    (["neuroimag", "fmri", "eeg", "神经影像", "脑电", "脑磁"], [
        {"name": "NeuroImage", "url": "", "rss": "", "category": "neuroimaging"},
        {"name": "Human Brain Mapping", "url": "", "rss": "", "category": "neuroimaging"},
        {"name": "Magnetic Resonance in Medicine", "url": "", "rss": "", "category": "neuroimaging"},
    ]),
    (["car-t", "car t", "immunotherapy", "免疫治疗", "cart"], [
        {"name": "Molecular Therapy", "url": "", "rss": "", "category": "immunotherapy"},
        {"name": "Journal for ImmunoTherapy of Cancer", "url": "", "rss": "", "category": "immunotherapy"},
        {"name": "Blood", "url": "", "rss": "", "category": "immunotherapy"},
    ]),
    (["heart failure", "cardiology", "cardiac", "心衰", "心力衰竭", "心血管", "心脏病"], [
        {"name": "Circulation", "url": "", "rss": "", "category": "cardiology"},
        {"name": "European Heart Journal", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Journal of the American College of Cardiology", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Circulation Research", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Cardiovascular Research", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Heart Rhythm", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Journal of the American Heart Association", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Nature Reviews Cardiology", "url": "", "rss": "", "category": "cardiology"},
        {"name": "JACC: Heart Failure", "url": "", "rss": "", "category": "cardiology"},
        {"name": "Journal of Cardiac Failure", "url": "", "rss": "", "category": "cardiology"},
    ]),
]
def _expand_fields(fields: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for field in fields or []:
        text = str(field)
        candidates = [text]
        for zh, english in _ZH_FIELD_EN.items():
            if zh in text:
                candidates.extend(english)
        for term in candidates:
            key = term.casefold().strip()
            if key and key not in seen:
                seen.add(key)
                out.append(term)
    return out


_GENERAL_JOURNALS = [
    {"name": "Nature", "url": "https://www.nature.com/", "rss": "https://www.nature.com/nature.rss",
     "category": "general"},
    {"name": "Science", "url": "https://www.science.org/", "rss": "", "category": "general"},
    {"name": "Cell", "url": "https://www.cell.com/", "rss": "", "category": "general"},
    {"name": "Nature Communications", "url": "https://www.nature.com/ncomms",
     "rss": "https://www.nature.com/ncomms.rss", "category": "general"},
    {"name": "Science Advances", "url": "https://www.science.org/journal/sciadv", "rss": "",
     "category": "general"},
    {"name": "PNAS", "url": "https://www.pnas.org/", "rss": "", "category": "general"},
]
_PRESET_LABELS = {"neuroscience": "神经科学", "oncology": "肿瘤学", "critical-care": "重症医学"}

_ZH_FIELD_EN = {
    "心衰": ["heart failure"], "心力衰竭": ["heart failure"],
    "心血管": ["cardiovascular", "cardiology"], "心脏病": ["cardiology", "heart"],
    "脑机接口": ["brain-computer interface", "BCI"], "神经调控": ["neuromodulation"],
    "癫痫": ["epilepsy"], "睡眠": ["sleep"], "神经影像": ["neuroimaging"], "脑成像": ["neuroimaging"],
    "脑电": ["EEG"], "脑磁": ["MEG"], "功能磁共振": ["fMRI"],
    "阿尔茨海默": ["Alzheimer"], "帕金森": ["Parkinson"],
    "抑郁": ["depression"], "精神分裂": ["schizophrenia"], "焦虑": ["anxiety"], "成瘾": ["addiction"],
    "肿瘤": ["cancer", "oncology"], "癌症": ["cancer", "oncology"], "免疫治疗": ["immunotherapy"],
    "CAR-T": ["CAR-T", "immunotherapy"], "干细胞": ["stem cell"], "心肌细胞": ["cardiomyocytes"],
    "线粒体": ["mitochondria"], "外泌体": ["exosomes"], "骨髓": ["bone marrow"],
    "造血": ["hematopoietic"], "组织工程": ["tissue engineering"], "类器官": ["organoid"],
    "基因编辑": ["gene editing", "CRISPR"], "单细胞": ["single-cell"], "肠道菌群": ["gut microbiome"],
}

_DOMAIN_EN = {
    "critical-care": ["critical care", "intensive care", "sepsis", "critical illness"],
    "neuroscience": ["neuroscience", "neural", "brain", "neuro", "cognitive", "cognition"],
    "oncology": ["oncology", "cancer", "tumor", "tumour", "carcinoma", "leukemia", "lymphoma"],
    "psychiatry": ["psychiatry", "psychiatric", "depression", "schizophrenia", "anxiety",
                   "addiction", "bipolar", "ptsd"],
    "forestry": ["forest", "soil", "erosion", "hydrology", "vegetation", "afforestation", "watershed"],
}
_DOMAIN_ZH = {
    "critical-care": ["重症", "危重", "脓毒症", "重症监护"],
    "neuroscience": ["神经", "脑", "认知"],
    "oncology": ["肿瘤", "癌", "瘤"],
    "psychiatry": ["精神", "抑郁", "焦虑", "成瘾", "心理"],
    "forestry": ["林", "土壤", "侵蚀", "植被"],
}
_FEED_PAPER_HOSTS = ("nature.com/subjects/", "nature.com/mp.rss", "nature.com/nm.rss", "nature.com/nn.rss",
                     "nature.com/nrc.rss", "nature.com/natcancer.rss", "nature.com/npjmentalhealth.rss",
                     "nature.com/natmentalhealth.rss", "cell.com/action/showFeed",
                     "psychiatryonline.org/action/showFeed", "thelancet.com/rssfeed",
                     "science.org/action/showFeed")

_STREAM_PROMPT = """You help a researcher start a NeuroDaily search profile.
Using the current spec and the user's message, do ALL of the following in one reply:
1. Write one or two short sentences in the user's language: acknowledge the scholars and research fields you understood (merge the message with the current spec). Ask exactly ONE short question only if neither scholars nor fields are known yet.
2. Then on a new line output exactly this marker: <<<SPEC>>>
3. Then output ONE JSON object:
   {"scholars": [...], "fields": [...], "exclude": [...], "journals": [...], "orcids": [...], "affiliations": [...], "remove": [...]}
   "remove": items the user asked to delete (person / field / journal).
   Use [] for empty lists. Keep values short. Do not invent people. Copy ORCID iDs exactly when the user gives them.
   Output nothing after the JSON.
The JSON is machine-read; the sentences before the marker are shown to the user.
"""


class BuilderNotice(ValueError):
    """An expected, user-facing message that can be sent in a stream."""


class NeedsDisambiguation(Exception):
    def __init__(self, payload: dict):
        super().__init__(payload.get("message") or "scholar needs disambiguation")
        self.payload = payload


def _slug(value: str) -> str:
    slug = re.sub(r"[\W_]+", "-", str(value or "").casefold()).strip("-")
    return slug[:60] or "new-profile"


def _skill_dir(env_name: str, default: Path) -> Path:
    return Path(os.environ.get(env_name, default)).expanduser()


_SEGMENT_STOP = {"我", "的", "是", "有", "和", "与", "对", "也", "interested", "and", "also"}


def _clean_list(values) -> list[str]:
    out = []
    for value in values or []:
        text = " ".join(str(value or "").split())
        if text and text not in out:
            out.append(text)
    return out


class ConfigBuilder:
    def __init__(self, config_path: str | None = None, *, retrieve: bool = True):
        self.config_path = str(config_path or Config.default_path())
        self.sessions: dict[str, dict] = {}
        self._scholar_cache: dict[tuple, list[dict]] = {}
        self._journal_cache: dict[tuple, list[dict]] = {}
        self._retrieve = retrieve
        self._lock = Lock()

    def start(self) -> dict:
        conversation_id = uuid.uuid4().hex
        with self._lock:
            self.sessions[conversation_id] = {
                "id": conversation_id,
                "operation": Lock(),
                "messages": [],
                "spec": {"scholars": [], "fields": [], "exclude": [], "journals": [], "orcids": [],
                         "affiliations": [], "exclude_journals": []},
                "draft": None,
            }
        return self.state(conversation_id)

    def _session(self, conversation_id: str) -> dict:
        session = self.sessions.get(conversation_id)
        if session is None:
            raise LookupError("builder conversation not found")
        return session

    @contextmanager
    def _editing(self, conversation_id):
        session = self._session(conversation_id)
        if not session["operation"].acquire(blocking=False):
            raise BuilderNotice("这段对话正在处理上一项操作，请稍后再试。")
        try:
            yield session
        finally:
            session["operation"].release()

    def state(self, conversation_id: str) -> dict:
        session = self._session(conversation_id)
        return {
            "conversation_id": conversation_id,
            "messages": list(session["messages"]),
            "spec": {key: list(value) for key, value in session["spec"].items()},
            "ready": bool(session["spec"]["fields"] or session["spec"]["scholars"]),
            "draft": session["draft"],
        }

    def message(self, conversation_id: str, text: str) -> dict:
        with self._editing(conversation_id) as session:
            session["draft"] = None
            self._message(session, text)
            return self.state(conversation_id)

    def _message(self, session, text):
        session["messages"].append({"role": "user", "content": text})
        extracted, reply = self._understand(session["spec"], text)
        extracted = self._augment(extracted, text)
        self._apply_removals(session["spec"], extracted.pop("remove", []))
        for key in ("scholars", "fields", "exclude", "journals", "orcids", "affiliations"):
            merged = _clean_list([*session["spec"][key], *(extracted.get(key) or [])])
            session["spec"][key] = merged
        session["messages"].append({"role": "assistant", "content": reply})

    def stream_message(self, conversation_id: str, text: str):
        """Stream the reply (one model call) and update the spec from its JSON tail."""
        with self._editing(conversation_id) as session:
            session["draft"] = None
            yield from self._stream_message(session, text)

    def _stream_message(self, session, text):
        session["messages"].append({"role": "user", "content": text})
        provider = ai_summary.load_cfg()
        key = ai_summary.api_key(provider)
        if key:
            outcome = self._agent_turn(session)
            if outcome is not None:
                reply, extracted = outcome
                for start in range(0, len(reply), 24):
                    yield reply[start:start + 24]
                if extracted is None:
                    try:
                        extracted, _ = self._understand_llm(provider, key, session["spec"], text)
                    except Exception:
                        extracted = None
                if extracted is None:
                    session["messages"].append({"role": "assistant", "content": reply.strip() or _CLARIFY})
                    if not reply.strip():
                        yield _CLARIFY
                    return
                extracted = self._augment(extracted, text)
                self._apply_removals(session["spec"], extracted.pop("remove", []))
                for name in ("scholars", "fields", "exclude", "journals", "orcids", "affiliations"):
                    session["spec"][name] = _clean_list([*session["spec"][name], *(extracted.get(name) or [])])
                session["messages"].append({"role": "assistant",
                                            "content": reply.strip() or self._default_reply(session["spec"])})
                return
        marker = "<<<SPEC>>>"
        full = ""
        emitted = 0
        if key:
            failed = False
            try:
                for token in self._stream_reply(provider, key, session["spec"], text):
                    full += token
                    visible = full.split(marker, 1)[0]
                    if marker not in full:
                        # A tool delimiter can straddle any two streamed chunks.
                        for size in range(len(marker) - 1, 0, -1):
                            if visible.endswith(marker[:size]):
                                visible = visible[:-size]
                                break
                    if len(visible) > emitted:
                        yield visible[emitted:]
                        emitted = len(visible)
            except Exception:
                failed = True
            visible = full.split(marker, 1)[0]
            spec_tail = full.split(marker, 1)[1] if marker in full else ""
            extracted = None if failed else self._parse_spec(spec_tail)
            if extracted is None:
                retry_reply = ""
                try:
                    extracted, retry_reply = self._understand_llm(provider, key, session["spec"], text)
                except Exception:
                    extracted = None
                if extracted is None:
                    message = (visible.strip() + "\n" + _CLARIFY).strip() if visible.strip() else _CLARIFY
                    session["messages"].append({"role": "assistant", "content": message})
                    yield ("\n" + _CLARIFY) if visible.strip() else _CLARIFY
                    return
                if not visible.strip():
                    visible = retry_reply or self._default_reply(session["spec"])
                    yield visible
        else:
            extracted, reply = self._understand_heuristic(text)
            visible = reply
            yield reply
        extracted = self._augment(extracted, text)
        self._apply_removals(session["spec"], extracted.pop("remove", []))
        for name in ("scholars", "fields", "exclude", "journals", "orcids", "affiliations"):
            session["spec"][name] = _clean_list([*session["spec"][name], *(extracted.get(name) or [])])
        session["messages"].append({"role": "assistant",
                                    "content": visible.strip() or self._default_reply(session["spec"])})

    @staticmethod
    def _parse_spec(raw: str) -> dict | None:
        if not raw or "{" not in raw:
            return None
        try:
            data = json.loads(raw[raw.find("{"):raw.rfind("}") + 1])
        except (ValueError, TypeError):
            return None
        return _validate_spec(data)

    def _stream_reply(self, provider: dict, key: str, spec: dict, text: str):
        messages = [
            {"role": "system", "content": _STREAM_PROMPT},
            {"role": "user", "content": json.dumps({"spec": spec, "message": text}, ensure_ascii=False)},
        ]
        request = {"model": provider["model"], "stream": True, "temperature": 0.3, "messages": messages}
        base = ai_summary._api_base(provider["base_url"])
        options = self._provider_options(key, 60)
        with ai_summary._AI_CLIENT.stream(
            "POST", base + "/chat/completions", json=request, **options,
        ) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if not line or not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    delta = json.loads(data)["choices"][0].get("delta", {}).get("content")
                except (KeyError, IndexError, TypeError, json.JSONDecodeError):
                    continue
                if delta:
                    yield delta

    @staticmethod
    def _provider_options(key: str, timeout: int) -> dict:
        if sjtu_model.proxy_enabled():
            return {"headers": sjtu_model.proxy_headers(timeout), "timeout": sjtu_model.proxy_timeout(timeout)}
        return {"headers": {"Authorization": f"Bearer {key}"}, "timeout": timeout}

    def _understand(self, spec: dict, text: str) -> tuple[dict, str]:
        provider = ai_summary.load_cfg()
        key = ai_summary.api_key(provider)
        if key:
            try:
                return self._understand_llm(provider, key, spec, text)
            except Exception:
                return {}, _CLARIFY
        return self._understand_heuristic(text)

    def _run_tool(self, name: str, args: dict) -> str:
        try:
            if name == "search_works":
                return self._tool_search_works(str(args.get("query") or ""))
            if name == "search_authors":
                return self._tool_search_authors(str(args.get("name") or ""), args.get("affiliation"))
            if name == "web_search":
                return self._tool_web_search(str(args.get("query") or ""))
            if name == "fetch_url":
                return self._tool_fetch_url(str(args.get("url") or ""))
        except Exception:  # Do not send private request details to the model.
            return json.dumps({"error": "retrieval failed"})
        return json.dumps({"error": "unknown tool"})

    @staticmethod
    def _tool_search_works(query: str, limit: int = 50) -> str:
        from .sources.http import get
        response = get("https://api.openalex.org/works", params={
            "filter": f"title_and_abstract.search:{query}", "per-page": min(limit, 50),
            "sort": "cited_by_count:desc"}, timeout=25)
        if response is None or response.status_code != 200:
            return json.dumps({"error": "OpenAlex unavailable"})
        journals, topics = {}, {}
        for work in response.json().get("results", []):
            source = ((work.get("primary_location") or {}).get("source") or {})
            name = str(source.get("display_name") or "").strip()
            if name and not any(t in name.casefold() for t in (
                    "arxiv", "biorxiv", "medrxiv", "research square", "ssrn", "preprints", "orbi", "pubmed")):
                journals[name] = journals.get(name, 0) + 1
            for topic in work.get("topics") or []:
                label = str((topic or {}).get("display_name") or "").strip()
                if label:
                    topics[label] = topics.get(label, 0) + 1
        top = lambda rows: [k for k, _ in sorted(rows.items(), key=lambda item: -item[1])]
        return json.dumps({"journals": top(journals)[:15], "topics": top(topics)[:20]}, ensure_ascii=False)

    @staticmethod
    def _tool_search_authors(name: str, affiliation: str | None = None) -> str:
        from .sources.http import get
        response = get("https://api.openalex.org/authors", params={"search": name, "per-page": 10}, timeout=25)
        if response is None or response.status_code != 200:
            return json.dumps({"error": "OpenAlex unavailable"})
        rows = []
        for row in response.json().get("results", []):
            inst = ""
            last = row.get("last_known_institutions") or []
            if last:
                inst = str((last[0] or {}).get("display_name") or "")
            topics = [str((t or {}).get("display_name") or "") for t in (row.get("topics") or [])][:8]
            rows.append({"name": row.get("display_name"), "affiliation": inst,
                         "orcid": str(row.get("orcid") or "").replace("https://orcid.org/", ""),
                         "works": row.get("works_count"), "topics": topics})
        return json.dumps(rows[:8], ensure_ascii=False)

    @staticmethod
    def _tool_web_search(query: str) -> str:
        from urllib.parse import parse_qs, unquote, urlsplit

        from .sources.http import get
        response = get("https://lite.duckduckgo.com/lite/", params={"q": query}, timeout=20,
                       user_agent="Mozilla/5.0")
        if response is None or response.status_code != 200:
            return json.dumps({"error": "web search unavailable"})
        results, seen = [], set()
        for href, title in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', response.text, re.S):
            href = href.strip()
            if href.startswith("//duckduckgo.com/l/?uddg="):
                target = parse_qs(urlsplit("https:" + href).query).get("uddg", [""])[0]
                href = unquote(target)
            if not href.startswith("http"):
                continue
            title = re.sub(r"<[^>]+>", "", title).strip()
            if title and href not in seen:
                seen.add(href)
                results.append({"title": title[:140], "url": href})
            if len(results) >= 6:
                break
        return json.dumps(results, ensure_ascii=False)

    @staticmethod
    def _tool_fetch_url(url: str) -> str:
        from .sources.http import get
        if not url.startswith("http"):
            return json.dumps({"error": "invalid url"})
        response = get(url, timeout=15, user_agent="Mozilla/5.0", untrusted_url=True)
        if response is None or response.status_code != 200:
            return json.dumps({"error": "fetch failed"})
        text = re.sub(r"<script.*?</script>|<style.*?</style>", " ", response.text, flags=re.S | re.I)
        text = re.sub(r"<[^>]+>", " ", text)
        text = re.sub(r"\s+", " ", text)
        return json.dumps({"text": text[:4000]}, ensure_ascii=False)

    def _agent_turn(self, session: dict):
        provider = ai_summary.load_cfg()
        key = ai_summary.api_key(provider)
        if not key or not provider.get("base_url") or not provider.get("model"):
            return None
        messages = [{"role": "system", "content": _AGENT_PROMPT}]
        for item in session["messages"]:
            if item.get("role") in ("user", "assistant"):
                messages.append({"role": item["role"], "content": item.get("content") or ""})
        remaining = 3
        while True:
            body = {"model": provider["model"], "messages": messages, "tools": _TOOL_DEFS,
                    "tool_choice": "auto" if remaining else "none", "temperature": 0.2}
            try:
                response = ai_summary._AI_CLIENT.post(
                    provider["base_url"].rstrip("/") + "/chat/completions",
                    json=body, **self._provider_options(key, 45))
            except httpx.RequestError:
                if sjtu_model.proxy_enabled():
                    raise
                return None
            if response.status_code != 200:
                if sjtu_model.proxy_enabled() and response.status_code in (429, 502, 503, 504):
                    raise BuilderNotice("模型暂不可用或排队超时，请稍后重试。")
                return None
            try:
                message = response.json()["choices"][0]["message"]
            except (ValueError, KeyError, IndexError, TypeError):
                return None
            if not isinstance(message, dict):
                return None
            calls = message.get("tool_calls") or []
            if calls:
                if not remaining or not isinstance(calls, list):
                    return None
                calls = calls[:remaining]
                if any(not isinstance(call, dict) or not isinstance(call.get("function"), dict)
                       for call in calls):
                    return None
                remaining -= len(calls)
                messages.append({"role": "assistant", "content": message.get("content") or "",
                                 "tool_calls": calls})
                for call in calls:
                    function = call.get("function") or {}
                    try:
                        args = json.loads(function.get("arguments") or "{}")
                    except (ValueError, TypeError):
                        args = {}
                    if not isinstance(args, dict):
                        args = {}
                    messages.append({"role": "tool", "tool_call_id": call.get("id"),
                                     "content": self._run_tool(function.get("name"), args)})
                continue
            content = message.get("content")
            return self._split_agent_output(content) if isinstance(content, str) else None

    @staticmethod
    def _split_agent_output(content: str):
        marker = "<<<SPEC>>>"
        if marker in content:
            reply, _, tail = content.partition(marker)
            return reply.strip(), ConfigBuilder._parse_spec(tail)
        if "{" in content:
            start = content.find("{")
            return content[:start].strip() or content.strip(), ConfigBuilder._parse_spec(content[start:])
        return content.strip(), None

    def _understand_llm(self, provider: dict, key: str, spec: dict, text: str) -> tuple[dict, str]:
        messages = [
            {"role": "system", "content": _BUILDER_PROMPT},
            {"role": "user", "content": json.dumps({"spec": spec, "message": text}, ensure_ascii=False)},
        ]
        message = ai_summary._chat_request(
            provider["base_url"], provider["model"], key, messages, None, 45,
            temperature=0.2, response_format={"type": "json_object"},
        )
        raw = message.get("content")
        if isinstance(raw, list):
            raw = "".join(part.get("text", "") for part in raw if isinstance(part, dict))
        if not isinstance(raw, str) or "{" not in raw:
            raise ValueError("no json")
        data = json.loads(raw[raw.find("{"):raw.rfind("}") + 1])
        extracted = _validate_spec(data)
        if extracted is None:
            raise ValueError("模型返回的结构不符合要求")
        reply = str(data.get("reply") or "").strip()
        if not reply:
            reply = self._default_reply({**spec, **extracted})
        return extracted, reply

    @staticmethod
    def _extract_affiliations(text: str) -> list[str]:
        found = []
        match = re.search(r"(?:机构|单位|affiliation|institution)\s*[:：]?\s*([^\n，,；;。]{2,60})",
                          text, re.IGNORECASE)
        if match:
            found.append(match.group(1))
        for pattern in (r"([A-Z][A-Za-z.&'\- ]{1,50}(?:University|Institute|Hospital|College|Laboratory|School))",
                        r"([\u4e00-\u9fff]{2,20}(?:大学|学院|研究所|研究院|医院))"):
            found.extend(re.findall(pattern, text))
        return _clean_list([item.strip(" ，,;；。") for item in found])

    @classmethod
    def _augment(cls, extracted: dict, text: str) -> dict:
        orcids = _clean_list(_ORCID_RE.findall(text))
        if orcids:
            extracted["orcids"] = _clean_list([*(extracted.get("orcids") or []), *orcids])
        affiliations = cls._extract_affiliations(text)
        if affiliations and not extracted.get("affiliations"):
            extracted["affiliations"] = affiliations
        return extracted

    @staticmethod
    def _removals(text: str) -> list[str]:
        lowered = text.casefold()
        for marker in ("删除", "删掉", "去掉", "移除", "remove", "delete", "drop"):
            index = lowered.find(marker)
            if index >= 0:
                chunk = text[index + len(marker):]
                for sep in ("、", "，", ",", "；", ";", "\n", " 和 ", "和", "与", " and ", "&"):
                    chunk = chunk.replace(sep, "\n")
                parts = [part.strip(" :：，,。.期刊杂志学者作者领域") for part in chunk.splitlines()]
                return _clean_list([part for part in parts if part])
        return []

    @staticmethod
    def _additions(text: str) -> dict:
        result = {"scholars": [], "fields": [], "journals": []}
        lowered = text.casefold()
        marker = ""
        index = -1
        for candidate in ("加上", "添加", "再加", "增加", "补充", "加入", "add", "include"):
            found = lowered.find(candidate)
            if found >= 0 and (index < 0 or found < index):
                index, marker = found, candidate
        if index < 0:
            return result
        chunk = text[index + len(marker):]
        for sep in ("、", "，", ",", "；", ";", "\n", " 和 ", "和", "与", " and ", "&"):
            chunk = chunk.replace(sep, "\n")
        for part in chunk.splitlines():
            part = part.strip(" :：，,。这些上")
            if not part:
                continue
            low = part.casefold()
            if part.startswith(("学者", "作者")):
                result["scholars"].append(part[2:].strip())
            elif part.startswith(("期刊", "杂志")):
                result["journals"].append(part[2:].strip())
            elif any(tok in low for tok in ("journal", "ieee", "nature", "science", "cell", "letters",
                                             "transactions", "proceedings", "学报", "杂志", "期刊")):
                result["journals"].append(part)
            else:
                result["fields"].append(part)
        return {key: _clean_list(value) for key, value in result.items()}

    @staticmethod
    def _apply_removals(spec: dict, terms: list[str]) -> None:
        for term in terms or []:
            lowered = str(term).strip().casefold()
            if not lowered:
                continue
            for key in ("scholars", "fields", "exclude", "journals"):
                if key in spec:
                    spec[key] = [value for value in spec[key] if lowered not in value.casefold()]
            spec.setdefault("exclude_journals", [])
            spec["exclude_journals"] = _clean_list([*spec["exclude_journals"], str(term).strip()])

    def _understand_heuristic(self, text: str) -> tuple[dict, str]:
        lowered = text.casefold()
        side_markers = ("删除", "删掉", "去掉", "移除", "remove", "delete", "drop",
                        "加上", "添加", "再加", "增加", "补充", "加入", "add", "include")
        cut = min([lowered.find(marker) for marker in side_markers if lowered.find(marker) >= 0],
                  default=-1)
        head = text if cut < 0 else text[:cut]
        orcids = _clean_list(_ORCID_RE.findall(text))
        cleaned = re.sub(r"(?i)\borcid(?:\s*id)?\b", " ", _ORCID_RE.sub(" ", head))
        affiliations = self._extract_affiliations(cleaned)
        for affiliation in affiliations:
            cleaned = cleaned.replace(affiliation, " ")
        markers = {
            "scholars": ["学者", "作者", "老师", "scholars", "scholar", "authors", "author", "researchers"],
            "fields": ["领域", "方向", "兴趣", "主题", "fields", "field", "topics", "topic", "areas"],
            "exclude": ["排除", "不要", "exclude", "avoid"],
            "journals": ["期刊", "journals", "journal"],
            "affiliations": ["机构", "单位", "研究所", "研究院", "大学", "医院", "affiliation", "institution"],
        }
        extracted = {key: self._segment(cleaned, names, markers, key) for key, names in markers.items()}
        extracted["orcids"] = orcids
        extracted["affiliations"] = affiliations
        if not extracted["fields"] and not extracted["scholars"]:
            extracted["fields"] = self._fallback_fields(cleaned)
        removals = self._removals(text)
        if removals:
            extracted["remove"] = removals
        additions = self._additions(text)
        for key in ("scholars", "fields", "journals"):
            if additions.get(key):
                extracted[key] = _clean_list([*(extracted.get(key) or []), *additions[key]])
        return extracted, self._default_reply(extracted)

    @staticmethod
    def _fallback_fields(text: str) -> list[str]:
        cleaned = " ".join(re.sub(r"(?i)\borcid(?:\s*id)?\b", " ",
                                   _ORCID_RE.sub(" ", str(text or ""))).split())
        leads = ("我想研究", "我想关注", "我主要研究", "我主要做", "我做的是", "我感兴趣的是",
                 "我感兴趣", "我对", "我关心", "研究方向是", "研究方向", "研究领域是", "研究领域",
                 "主题是", "主题", "方向是", "方向", "研究", "关注", "感兴趣的是", "感兴趣",
                 "i am interested in", "i'm interested in", "i work on", "i study",
                 "working on", "research on", "research", "about")
        lowered = cleaned.casefold()
        for lead in leads:
            if lowered.startswith(lead.casefold()):
                cleaned = cleaned[len(lead):].strip(" :：，,")
                break
        if not cleaned or cleaned.casefold() in {"你好", "hi", "hello", "在吗", "谢谢", "thanks"}:
            return []
        for sep in ("、", "，", ",", "；", ";", "\n", " 和 ", "和", "与", " and ", "&", "/", "|"):
            cleaned = cleaned.replace(sep, "\n")
        parts = [part.strip(" :：，,。.") for part in cleaned.splitlines()]
        return _clean_list([part for part in parts if 2 <= len(part) <= 60
                            and part.casefold() not in _SEGMENT_STOP])

    @staticmethod
    def _segment(text: str, names: list[str], all_markers: dict, category: str) -> list[str]:
        lowered = text.casefold()
        positions_by_start = {}
        for marker in names:
            start = lowered.find(marker.casefold())
            if start >= 0:
                end = start + len(marker)
                if start not in positions_by_start or end > positions_by_start[start]:
                    positions_by_start[start] = end
        positions = list(positions_by_start.items())
        if not positions:
            return []
        boundaries = []
        for other, nameset in all_markers.items():
            if other == category:
                continue
            for marker in nameset:
                idx = lowered.find(marker.casefold())
                while idx >= 0:
                    boundaries.append(idx)
                    idx = lowered.find(marker.casefold(), idx + 1)
        found = []
        for start, end in positions:
            later = [b for b in boundaries if b > start]
            stop = min(later) if later else len(text)
            chunk = text[end:stop]
            for sep in ("，", ",", "、", "；", ";", "\n", "和", "与", " and ", "&"):
                chunk = chunk.replace(sep, "\n")
            for part in chunk.splitlines():
                part = part.strip(" :：是为有包括")
                if part and part.casefold() not in _SEGMENT_STOP and 1 <= len(part) <= 60:
                    found.append(part)
        return _clean_list(found)

    @staticmethod
    def _default_reply(spec: dict) -> str:
        fields = spec.get("fields") or []
        scholars = spec.get("scholars") or []
        if not fields:
            return "还需要一个研究领域，例如 D、E、F。"
        pieces = []
        if scholars:
            pieces.append("学者：" + "、".join(scholars))
        pieces.append("领域：" + "、".join(fields))
        return "，".join(pieces) + "。可以继续补充，或点击“生成配置”。"

    def build(self, conversation_id: str) -> dict:
        with self._editing(conversation_id) as session:
            session["draft"] = None
            session["base_version"] = Config.load(self.config_path).version()
            return self._build(session)

    def _build(self, session):
        conversation_id = session["id"]
        spec = session["spec"]
        if not spec["fields"] and not spec["scholars"]:
            raise ValueError("请先告诉我研究领域或想关注的学者")
        if spec["fields"]:
            profile = self._build_from_fields(spec)
        else:
            profile = self._build_from_default(spec)
        if not isinstance(profile, dict) or not isinstance(profile.get("config"), dict):
            raise ValueError("生成的配置缺少有效的 config 对象。")
        config = profile["config"]
        config.setdefault("search", {})
        if not isinstance(config["search"], dict):
            raise ValueError("生成的配置中 search 必须是对象。")
        config["search"]["authors"] = spec["scholars"]
        config["search"]["author_mode"] = "intersect"
        try:
            self._enrich(config, spec)
        except NeedsDisambiguation as exc:
            return {"conversation_id": conversation_id, "needs_disambiguation": exc.payload,
                    "profile": None, "errors": []}
        errors = validate(config)
        if errors:
            raise ValueError("；".join(errors[:5]))
        profile = export_profile(Config.from_dict(config))
        if len(json.dumps(profile, ensure_ascii=False, allow_nan=False).encode("utf-8")) > MAX_BYTES:
            raise ValueError("配置超过 256 KiB，请减少检索条件。")
        import_profile(profile, DEFAULT_CONFIG())
        session["draft"] = profile
        return {"conversation_id": conversation_id, "profile": profile,
                "spec": {key: list(value) for key, value in spec.items()}, "errors": []}

    def _build_from_fields(self, spec: dict) -> dict:
        topic_dir = _skill_dir("NEURODAILY_TOPIC_SKILL", SKILL_TOPIC)
        script = topic_dir / "scripts" / "build_topic_profile.py"
        fields = spec["fields"]
        if not script.exists():
            return self._build_from_default(spec, fields)
        topic = {"topic": fields[0], "subtopics": fields[1:], "aliases": _expand_fields(fields)[1:],
                 "exclude": spec["exclude"], "scholars": spec["scholars"], "author_mode": "intersect"}
        if spec["journals"]:
            topic["journals"] = spec["journals"]
        with tempfile.TemporaryDirectory(prefix="builder-topic-") as directory:
            work = Path(directory)
            topic_path = work / "topic.json"
            topic_path.write_text(json.dumps(topic, ensure_ascii=False), encoding="utf-8")
            profile_path = work / "profile.json"
            proc = subprocess.run([sys.executable, str(script), str(topic_path), "--out", str(profile_path)],
                                  cwd=str(work), capture_output=True, text=True, timeout=120)
            if proc.returncode != 0 or not profile_path.exists():
                return self._build_from_default(spec, fields)
            return json.loads(profile_path.read_text(encoding="utf-8"))

    def _build_from_default(self, spec: dict, fields: list[str] | None = None) -> dict:
        fields = fields or spec["fields"]
        config = DEFAULT_CONFIG().to_dict()
        config["profile"] = _slug(fields[0] if fields else (spec["scholars"][0] if spec["scholars"] else "new"))
        if fields:
            quoted = " OR ".join(json.dumps(term, ensure_ascii=False) for term in fields)
            config["journals"] = [{"name": name} for name in spec["journals"]]
            config["policy_feeds"] = []
            config["search"] = {**config.get("search", {}), "query": quoted}
            config["global_keywords"] = list(fields)
            config["disciplines"] = [{
                "name": fields[0], "keywords": list(fields), "mesh_terms": [],
                "arxiv_cats": [], "bio_cats": [], "enabled": True,
            }]
        config["search"]["authors"] = spec["scholars"]
        config["search"]["author_mode"] = "intersect"
        return {"format": "neurodaily.profile", "version": 1, "config": config}

    def _enrich(self, config: dict, spec: dict) -> None:
        domain = self._detect_domain(spec["fields"])
        base = DEFAULT_CONFIG().to_dict()
        sources = {name: dict(opts) for name, opts in (base.get("sources") or {}).items()
                   if isinstance(opts, dict)}
        for name in ("europe_pmc", "openalex", "gdelt", "nih_brain"):
            sources.setdefault(name, {"enabled": True, "max_results": 40, "lookback_days": 7})
        for name, opts in (config.get("sources") or {}).items():
            if isinstance(opts, dict):
                merged = {**sources.get(name, {}), **opts}
                merged["enabled"] = True
                sources[name] = merged
        for opts in sources.values():
            opts["enabled"] = True
            if not isinstance(opts.get("max_results"), int) or opts["max_results"] < 1:
                opts["max_results"] = 40
            if not isinstance(opts.get("lookback_days"), int) or opts["lookback_days"] < 1:
                opts["lookback_days"] = 7
        config["sources"] = sources
        if domain not in {"neuroscience", "psychiatry"}:
            sources["nih_brain"]["enabled"] = False
        news = sources["google_news_zh"]
        if spec["fields"] and not news.get("query"):
            news["query"] = " OR ".join(spec["fields"][:10])
        if not config.get("policy_feeds"):
            config["policy_feeds"] = self._policy_feeds(domain)
        policy = config["sources"].get("policy")
        if isinstance(policy, dict):
            policy["feed_kinds"] = self._feed_kinds(config["policy_feeds"])
        excluded = {str(term).casefold() for term in (spec.get("exclude_journals") or [])}

        def blocked(name) -> bool:
            return str(name or "").casefold() in excluded

        journals = [row for row in (config.get("journals") or [])
                    if isinstance(row, dict) and row.get("name") and not blocked(row["name"])]
        seen = {str(row.get("name")).casefold() for row in journals}
        for row in self._scholar_journals(spec["scholars"], domain,
                                          spec.get("orcids") or [], spec.get("affiliations") or [],
                                          spec.get("fields") or []):
            key = str(row.get("name") or "").casefold()
            if key and key not in seen and not blocked(row["name"]):
                journals.append(row)
                seen.add(key)
        for row in self._retrieve_field_journals(spec["fields"]):
            key = str(row.get("name") or "").casefold()
            if key and key not in seen and not blocked(row["name"]):
                journals.append(row)
                seen.add(key)
        for row in self._field_journals(spec["fields"]):
            key = str(row.get("name") or "").casefold()
            if key and key not in seen and not blocked(row["name"]):
                journals.append(row)
                seen.add(key)
        config["journals"] = journals[:40]
        search = config.setdefault("search", {})
        search["journals"] = [row["name"] for row in config["journals"][:15]]
        search["journal_mode"] = "prefer" if config["journals"] else "any"
        conferences = config["sources"].get("conferences")
        if isinstance(conferences, dict):
            tag = {"neuroscience": "neuro", "psychiatry": "neuro",
                   "oncology": "oncology", "critical-care": "critical-care"}.get(domain)
            if tag:
                conferences["query"] = tag
            conferences["max_results"] = max(int(conferences.get("max_results") or 0), 80)

    @staticmethod
    def _policy_feeds(domain: str) -> list[str]:
        return list(_DOMAIN_FEEDS.get(domain, _DOMAIN_FEEDS["general"]))

    @staticmethod
    def _feed_kinds(feeds: list[str]) -> dict[str, str]:
        kinds = {}
        for url in feeds:
            if "fda.gov" in url:
                kinds[url] = "policy"
            elif any(host in url for host in _FEED_PAPER_HOSTS):
                kinds[url] = "paper"
            else:
                kinds[url] = "news"
        return kinds

    def _retrieve_field_journals(self, fields: list[str], limit: int = 12) -> list[dict]:
        if not self._retrieve:
            return []
        key = tuple(fields or [])
        if key in self._journal_cache:
            return self._journal_cache[key]
        from .sources.http import get

        counts: dict[str, dict] = {}
        queries = [term for term in _expand_fields(fields)
                   if any(ch.isascii() and ch.isalpha() for ch in term)]
        for term in queries[:3]:
            response = get("https://api.openalex.org/works", params={
                "filter": f"title_and_abstract.search:{term}",
                "per-page": 50, "sort": "cited_by_count:desc"}, timeout=25)
            if response is None or response.status_code != 200:
                continue
            try:
                rows = response.json().get("results", [])
            except ValueError:
                continue
            for work in rows:
                source = ((work.get("primary_location") or {}).get("source") or {})
                name = str(source.get("display_name") or "").strip()
                if not name:
                    continue
                low = name.casefold()
                if any(token in low for token in ("arxiv", "biorxiv", "medrxiv", "research square",
                                                  "ssrn", "preprints", "orbi", "pubmed")):
                    continue
                row = counts.setdefault(low, {"name": name,
                                              "url": str(source.get("homepage_url") or ""),
                                              "count": 0})
                row["count"] += 1
        ranked = sorted(counts.values(), key=lambda row: row["count"], reverse=True)[:limit]
        result = [{"name": row["name"], "url": row["url"], "rss": "", "category": "retrieved"}
                  for row in ranked]
        self._journal_cache[key] = result
        return result

    def _field_journals(self, fields: list[str]) -> list[dict]:
        domain = self._detect_domain(fields)
        rows: list[dict] = []
        seen: set[str] = set()

        def add(items) -> None:
            for row in items or []:
                if isinstance(row, dict) and row.get("name") and row["name"].casefold() not in seen:
                    seen.add(row["name"].casefold())
                    rows.append(dict(row))

        catalog = _skill_dir("NEURODAILY_SCHOLAR_SKILL", SKILL_SCHOLAR) / "references" / "domains.json"
        if catalog.exists():
            try:
                data = json.loads(catalog.read_text(encoding="utf-8"))
                domains = data.get("domains") or {}
                add(data.get("general_journals"))
                add((domains.get(domain) or {}).get("journals"))
            except (OSError, ValueError, TypeError):
                pass
        label = _PRESET_LABELS.get(domain)
        if label:
            try:
                from .presets import research_presets
                for preset in research_presets():
                    if preset["label"] == label:
                        add(preset.get("config", {}).get("journals"))
                        break
            except (ImportError, ValueError, TypeError):
                pass
        text = " ".join(_expand_fields(fields)).casefold()
        for needles, items in _SUB_FIELD_JOURNALS:
            if any(needle in text for needle in needles):
                add(items)
        if not rows:
            add(_GENERAL_JOURNALS)
        return rows

    def _detect_domain(self, fields: list[str]) -> str:
        text = " ".join(_expand_fields(fields)).casefold()
        scores = dict.fromkeys([*_DOMAIN_EN, *_DOMAIN_ZH], 0)
        for name in list(scores):
            scores[name] += sum(1 for kw in _DOMAIN_EN.get(name, []) if kw in text)
            scores[name] += sum(1 for kw in _DOMAIN_ZH.get(name, []) if kw in text)
        catalog = _skill_dir("NEURODAILY_SCHOLAR_SKILL", SKILL_SCHOLAR) / "references" / "domains.json"
        if catalog.exists():
            try:
                domains = json.loads(catalog.read_text(encoding="utf-8")).get("domains") or {}
                for name, cfg in domains.items():
                    if name in scores:
                        scores[name] += sum(1 for n in cfg.get("needles") or []
                                            if str(n).casefold() in text)
            except (OSError, ValueError, TypeError):
                pass
        best = max(scores, key=lambda name: scores[name])
        return best if scores[best] > 0 else "general"

    @staticmethod
    def _field_score(candidate: dict, fields: list[str]) -> int:
        text = " ".join([*(candidate.get("topics") or []),
                         *(candidate.get("concepts") or [])]).casefold()
        if not text:
            return 0
        stop = {"the", "and", "with", "from", "study", "using", "of", "in", "on", "for", "via", "into"}
        score = 0
        for field in _expand_fields(fields):
            for token in re.findall(r"[a-z][a-z\-]{2,}", str(field).casefold()):
                if token not in stop and token in text:
                    score += 1
        return score

    def _scholar_journals(self, scholars: list[str], domain: str,
                          orcids: list[str] | None = None,
                          affiliations: list[str] | None = None,
                          fields: list[str] | None = None) -> list[dict]:
        skill = _skill_dir("NEURODAILY_SCHOLAR_SKILL", SKILL_SCHOLAR)
        collect = skill / "scripts" / "collect_scholar.py"
        build = skill / "scripts" / "build_profile.py"
        if not scholars or not (collect.exists() and build.exists()):
            return []
        orcids = list(orcids or [])
        affiliations = list(affiliations or [])
        per_orcid = orcids if len(orcids) == len(scholars) else (
            [orcids[0]] if len(scholars) == 1 and orcids else [None] * len(scholars))
        per_aff = affiliations if len(affiliations) == len(scholars) else (
            [affiliations[0]] if len(scholars) == 1 and affiliations else [None] * len(scholars))
        rows: list[dict] = []
        seen: set[str] = set()
        for name, orcid, affiliation in zip(scholars[:3], per_orcid[:3], per_aff[:3]):
            cache_key = (name, orcid or "", affiliation or "", tuple(fields or []))
            if cache_key not in self._scholar_cache:
                result = self._collect_scholar_journals(
                    collect, build, name, domain, orcid, affiliation, fields)
                if result is None:
                    continue
                self._scholar_cache[cache_key] = result
            for row in self._scholar_cache[cache_key]:
                key = str(row.get("name") or "").casefold()
                if key and key not in seen:
                    seen.add(key)
                    rows.append(row)
        return rows

    @staticmethod
    def _collect_scholar_journals(collect, build, name: str, domain: str,
                                  orcid: str | None = None,
                                  affiliation: str | None = None,
                                  fields: list[str] | None = None) -> list[dict] | None:
        work = Path(tempfile.mkdtemp(prefix="builder-scholar-"))
        evidence = work / "evidence.json"
        profile = work / "profile.json"
        args = [sys.executable, str(collect), "--name", name, "--limit", "60", "--out", str(evidence)]
        if orcid:
            args += ["--orcid", orcid]
        if affiliation:
            args += ["--affiliation", affiliation]
        try:
            subprocess.run(args, cwd=str(work), capture_output=True, text=True, timeout=35)
            if not evidence.exists():
                return []
            data = json.loads(evidence.read_text(encoding="utf-8"))
            if not orcid:
                candidates = [row for row in data.get("author_candidates") or [] if isinstance(row, dict)]
                ambiguous = any("ambiguous" in str(w).lower() for w in data.get("warnings") or [])
                if ambiguous:
                    scored = sorted(
                        ((ConfigBuilder._field_score(row, fields or []), row) for row in candidates),
                        key=lambda item: (item[0], item[1].get("works") or 0), reverse=True)
                    best_score, best = scored[0] if scored else (0, None)
                    second = scored[1][0] if len(scored) > 1 else 0
                    best_orcid = str((best or {}).get("orcid") or "").replace("https://orcid.org/", "")
                    if (best and best_orcid and best_score >= 2
                            and (second == 0 or best_score >= 2 * second)):
                        return ConfigBuilder._collect_scholar_journals(
                            collect, build, name, domain, best_orcid,
                            best.get("affiliation") or affiliation, fields)
                    picks = [{"name": row.get("name"), "affiliation": row.get("affiliation"),
                              "orcid": str(row.get("orcid") or "").replace("https://orcid.org/", ""),
                              "works": row.get("works"), "score": score}
                             for score, row in scored]
                    fields_text = "、".join(fields or [])
                    suffix = f"（你关注的领域：{fields_text}）" if fields_text else ""
                    best_hint = (f"最可能是 {best.get('name')}"
                                 f"（{best.get('affiliation') or '机构未知'}）。"
                                 if best and best_score > 0 else "")
                    raise NeedsDisambiguation({
                        "name": name,
                        "candidates": picks[:5],
                        "fields": list(fields or []),
                        "message": f"无法确定你说的「{name}」是哪一位{suffix}。{best_hint}请确认，或提供 ORCID/机构。",
                    })
            if not data.get("works"):
                return []
            subprocess.run([sys.executable, str(build), str(evidence), "--name", name,
                            "--domain", domain, "--no-field-journals", "--out", str(profile)],
                           cwd=str(work), capture_output=True, text=True, timeout=35)
            if not profile.exists():
                return []
            config = json.loads(profile.read_text(encoding="utf-8")).get("config", {})
            return [dict(row) for row in config.get("journals", [])
                    if isinstance(row, dict) and row.get("name")]
        except (OSError, ValueError, subprocess.SubprocessError):
            return None
        finally:
            shutil.rmtree(work)

    def save(self, conversation_id: str, name: str, activate: bool = False) -> dict:
        with self._editing(conversation_id) as session:
            return self._save(session, name, activate)

    def _save(self, session, name, activate):
        profile = session["draft"]
        if profile is None:
            raise ValueError("请先生成并核对最新的配置。")
        slug = _slug(name)
        document = {**profile, "config": {**profile["config"], "profile": slug}}
        target = profile_path(slug)
        if activate:
            current = Config.load(self.config_path)
            if current.version() != session["base_version"]:
                raise ValueError("当前设置已改变，请重新生成并核对配置。")
            updated, _ = import_profile(document, current)
        with file_lock(config_lock_path(target)):
            if os.path.lexists(target):
                raise ValueError("同名配置已存在，请换一个名称。")
            write_config(target, Config.from_dict(document["config"]).to_dict(), origin="builder")
        if activate:
            updated.save(self.config_path, expected_version=session["base_version"], origin="builder")
        return {"conversation_id": session["id"], "profile": slug,
                "path": str(target), "activated": activate}
