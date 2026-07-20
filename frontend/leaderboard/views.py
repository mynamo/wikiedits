"""
Views are deliberately thin: fetch JSON from the FastAPI `api` service and
hand it straight to a template. No state lives in Django itself.
"""

import logging
from datetime import datetime

import requests
from django.conf import settings
from django.shortcuts import render

from .wiki import article_title, wiki_url

log = logging.getLogger(__name__)


def _get_json(url):
    try:
        resp = requests.get(url, timeout=3)
        resp.raise_for_status()
        return resp.json(), None
    except requests.RequestException as exc:
        log.warning("Failed to reach API at %s: %s", url, exc)
        return None, str(exc)


def _enrich(rows):
    """Add a display title and a Wikipedia link to each {article, ...} row."""
    for row in rows:
        article = row.get("article", "")
        row["title"] = article_title(article)
        row["url"] = wiki_url(article)
    return rows


def index(request):
    trending, e1 = _get_json(f"{settings.API_BASE_URL}/trending?n=5")
    leaderboard, e2 = _get_json(f"{settings.API_BASE_URL}/leaderboard?n=5")
    stats, e3 = _get_json(f"{settings.API_BASE_URL}/stats")
    return render(
        request,
        "leaderboard/index.html",
        {
            "trending": _enrich(trending or []),
            "leaderboard": _enrich(leaderboard or []),
            "total_edits": (stats or {}).get("total_edits"),
            "error": e1 or e2 or e3,
        },
    )


def history(request):
    events, error = _get_json(f"{settings.API_BASE_URL}/conflicts/history")
    for event in events or []:
        ts = event.get("ts")
        if ts is not None:
            event["ts_display"] = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
        event["url"] = wiki_url(f"{event.get('wiki', '')}:{event.get('title', '')}")
    return render(
        request,
        "leaderboard/history.html",
        {
            "events": events or [],
            "error": error,
        },
    )
