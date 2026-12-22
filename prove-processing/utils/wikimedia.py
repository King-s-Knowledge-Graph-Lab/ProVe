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


WBGETENTITIES_URL = "https://www.wikidata.org/w/api.php"
WBGETENTITIES_BATCH = 50  # API maximum ids per request for normal clients


def fetch_labels(entity_ids, timeout: int = 30) -> Dict[str, str]:
    """Fetch labels for items/properties via the Wikidata API (wbgetentities).

    Used instead of the Query Service: since the WDQS graph split, scholarly
    articles (e.g. every "cites work" object) are no longer in the main
    query.wikidata.org graph, so SPARQL returns no label for them.
    Returns {id: label} with "en" preferred over "mul"; ids without either
    label, and batches that fail, are left out (the error is logged).
    """
    import logging
    import requests

    log = logging.getLogger("prove_processing")
    ids = sorted({str(i) for i in entity_ids if i and str(i)[:1] in ("Q", "P", "L")})
    labels: Dict[str, str] = {}
    for start in range(0, len(ids), WBGETENTITIES_BATCH):
        batch = ids[start:start + WBGETENTITIES_BATCH]
        try:
            r = requests.get(
                WBGETENTITIES_URL,
                params={
                    "action": "wbgetentities",
                    "ids": "|".join(batch),
                    "props": "labels",
                    "languages": "|".join(LABEL_LANGUAGES),
                    "format": "json",
                    "formatversion": "2",
                },
                headers=WIKIMEDIA_HEADERS,
                timeout=timeout,
            )
            r.raise_for_status()
            data = r.json()
            if "error" in data:
                raise RuntimeError(data["error"].get("info", data["error"]))
            for entity_id, entity in data.get("entities", {}).items():
                label = pick_label(entity.get("labels", {}))
                if label:
                    labels[entity_id] = label
        except Exception as e:
            log.error(f"Error fetching labels for {len(batch)} ids: {e}")
    return labels


def literal_label(datavalue) -> Optional[str]:
    """Readable text for a claim value that is not a link to another item.

    `datavalue` is the stored repr of a Wikidata datavalue dict (or the dict).
    Returns None for item links (wikibase-entityid), which get their label
    from fetch_labels(), and for anything it cannot read.
    """
    import ast

    try:
        dv = ast.literal_eval(datavalue) if isinstance(datavalue, str) else datavalue
        kind, value = dv.get("type"), dv.get("value")
    except Exception:
        return None
    if kind == "string":
        return str(value)
    if kind == "monolingualtext":
        return value.get("text")
    if kind == "quantity":
        return str(value.get("amount", "")).lstrip("+") or None
    if kind == "time":
        t = str(value.get("time", ""))
        sign = "-" if t.startswith("-") else ""
        date = t.lstrip("+-").split("T")[0]            # YYYY-MM-DD
        precision = value.get("precision", 11)
        if precision >= 11:
            return sign + date
        if precision == 10:
            return sign + date[:7]
        return sign + date[:4].lstrip("0") if precision == 9 else sign + date[:4]
    if kind == "globecoordinate":
        return f"{value.get('latitude')}, {value.get('longitude')}"
    return None
