"""
Views are deliberately thin: fetch JSON from the FastAPI `api` service and
hand it straight to a template. No state lives in Django itself.
"""

import logging
from datetime import datetime

import requests
from django.conf import settings
from django.shortcuts import render

log = logging.getLogger(__name__)


def _get_json(url):
    try:
        resp = requests.get(url, timeout=3)
        resp.raise_for_status()
        return resp.json(), None
    except requests.RequestException as exc:
        log.warning("Failed to reach API at %s: %s", url, exc)
        return None, str(exc)


def index(request):
    leaderboard, error = _get_json(f"{settings.API_BASE_URL}/leaderboard")
    return render(
        request,
        "leaderboard/index.html",
        {
            "leaderboard": leaderboard or [],
            "error": error,
            "ws_url": settings.API_WS_URL,
        },
    )


def history(request):
    events, error = _get_json(f"{settings.API_BASE_URL}/conflicts/history")
    for event in events or []:
        ts = event.get("ts")
        if ts is not None:
            event["ts_display"] = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
    return render(
        request,
        "leaderboard/history.html",
        {
            "events": events or [],
            "error": error,
        },
    )
