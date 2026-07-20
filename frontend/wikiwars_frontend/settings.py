"""
Django settings for the WikiWars frontend.

Deliberately minimal: no database, no auth, no admin — the frontend has no
state of its own. It renders server-side by calling the FastAPI `api`
service, and the browser talks to that same API directly over WebSocket
for live updates.
"""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

SECRET_KEY = os.getenv("DJANGO_SECRET_KEY", "dev-only-secret-key-not-for-production")
DEBUG = os.getenv("DJANGO_DEBUG", "true").lower() == "true"
ALLOWED_HOSTS = ["*"]

INSTALLED_APPS = [
    "django.contrib.humanize",
    "django.contrib.staticfiles",
    "leaderboard",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.middleware.common.CommonMiddleware",
]

ROOT_URLCONF = "wikiwars_frontend.urls"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "DIRS": [],
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.debug",
                "django.template.context_processors.request",
            ],
        },
    },
]

WSGI_APPLICATION = "wikiwars_frontend.wsgi.application"

# No database — all state lives in Redis behind the API service.
DATABASES = {}

STATIC_URL = "static/"
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

# Server-side: Django -> api (e.g. "http://api:8000" inside docker-compose).
API_BASE_URL = os.getenv("WIKIWARS_API_URL", "http://localhost:8000")
# Browser-side: the page's own WebSocket client -> api directly. Must be
# reachable from the user's browser, so a docker-internal hostname like
# "api" won't work here — this needs the host-mapped address.
API_WS_URL = os.getenv("WIKIWARS_WS_URL", "ws://localhost:8000/ws/live")
