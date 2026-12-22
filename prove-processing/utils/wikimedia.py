"""Shared helpers for calling Wikidata / the Wikidata Query Service.

Wikimedia rejects requests whose User-Agent is generic or a placeholder
(e.g. "MyBot/1.0; mailto:your@email.com") with a 403 "Wikimedia Error" page,
see https://meta.wikimedia.org/wiki/User-Agent_policy. Every Wikidata/WDQS
call in prove-processing should send WIKIMEDIA_USER_AGENT.
"""
from typing import Dict, Optional

WIKIMEDIA_USER_AGENT = "ProVeBot/1.0 (https://www.wikidata.org/wiki/Wikidata:ProVe)"
WIKIMEDIA_HEADERS = {"User-Agent": WIKIMEDIA_USER_AGENT}

# Label languages to use, most preferred first. Many items now carry their
# name only as the language-neutral "mul" label (e.g. Q42 has no "en" label).
LABEL_LANGUAGES = ("en", "mul")


def pick_label(labels: Dict[str, dict]) -> Optional[str]:
    """Pick the best label from a Wikidata entity JSON `labels` dict."""
    for lang in LABEL_LANGUAGES:
        value = labels.get(lang, {}).get("value")
        if value:
            return value
    return None


def add_sparql_label(labels: Dict[str, str], langs: Dict[str, str], binding: dict) -> None:
    """Add one ?id/?label SPARQL binding to `labels`, preferring "en" over "mul".

    `langs` remembers the language chosen for each id, so a "mul" result that
    arrives after an "en" one does not overwrite it.
    """
    entity_id = binding["id"]["value"].split("/")[-1]
    lang = binding["label"].get("xml:lang", "")
    rank = LABEL_LANGUAGES.index(lang) if lang in LABEL_LANGUAGES else len(LABEL_LANGUAGES)
    current = langs.get(entity_id)
    current_rank = LABEL_LANGUAGES.index(current) if current in LABEL_LANGUAGES else len(LABEL_LANGUAGES) + 1
    if rank < current_rank:
        labels[entity_id] = binding["label"]["value"]
        langs[entity_id] = lang
