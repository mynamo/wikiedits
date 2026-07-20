from unittest.mock import Mock, patch

import requests
from django.test import SimpleTestCase

from leaderboard.wiki import article_title, wiki_url


def _json_response(payload):
    resp = Mock(status_code=200, json=lambda: payload)
    resp.raise_for_status = lambda: None
    return resp


def _by_url(mapping):
    """Return a requests.get side_effect that dispatches on the URL's path."""
    def _get(url, *args, **kwargs):
        for needle, payload in mapping.items():
            if needle in url:
                return _json_response(payload)
        return _json_response([])
    return _get


DEFAULT_API = {
    "/trending": [{"article": "enwiki:2026 Canadian wildfires", "edits": 42}],
    "/leaderboard": [{"article": "enwiki:Deaths in 2026", "score": 8.0}],
    "/stats": {"total_edits": 1234567},
}


class WikiUrlTests(SimpleTestCase):
    def test_wiki_url_for_enwiki(self):
        url = wiki_url("enwiki:Deaths in 2026")
        self.assertEqual(url, "https://en.wikipedia.org/wiki/Deaths_in_2026")

    def test_wiki_url_keeps_namespace_colon(self):
        url = wiki_url("enwiki:Talk:Leo Frank")
        self.assertEqual(url, "https://en.wikipedia.org/wiki/Talk:Leo_Frank")

    def test_wiki_url_other_language(self):
        self.assertEqual(wiki_url("dewiki:Berlin"), "https://de.wikipedia.org/wiki/Berlin")

    def test_wiki_url_special_project(self):
        self.assertEqual(
            wiki_url("commonswiki:File:Cat.jpg"),
            "https://commons.wikimedia.org/wiki/File:Cat.jpg",
        )

    def test_article_title_strips_wiki_prefix(self):
        self.assertEqual(article_title("enwiki:Talk:Leo Frank"), "Talk:Leo Frank")


class IndexViewTests(SimpleTestCase):
    @patch("leaderboard.views.requests.get")
    def test_renders_total_edits_hero(self, mock_get):
        mock_get.side_effect = _by_url(DEFAULT_API)
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        # humanize intcomma formatting
        self.assertContains(response, "1,234,567")

    @patch("leaderboard.views.requests.get")
    def test_renders_trending_and_conflict_cards_with_links(self, mock_get):
        mock_get.side_effect = _by_url(DEFAULT_API)
        response = self.client.get("/")

        self.assertContains(response, "Top 5 trending")
        self.assertContains(response, "Top 5 conflicts")
        # display title has no "enwiki:" prefix, but links to the real article
        self.assertContains(response, "2026 Canadian wildfires")
        self.assertContains(response, 'href="https://en.wikipedia.org/wiki/2026_Canadian_wildfires"')
        self.assertContains(response, 'href="https://en.wikipedia.org/wiki/Deaths_in_2026"')
        self.assertNotContains(response, "enwiki:")

    @patch("leaderboard.views.requests.get")
    def test_no_live_conflicts_section(self, mock_get):
        mock_get.side_effect = _by_url(DEFAULT_API)
        response = self.client.get("/")
        self.assertNotContains(response, "Live conflicts")
        self.assertNotContains(response, "WebSocket")

    @patch("leaderboard.views.requests.get")
    def test_shows_error_when_api_unreachable(self, mock_get):
        mock_get.side_effect = requests.ConnectionError("connection refused")
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Could not reach the API")

    @patch("leaderboard.views.requests.get")
    def test_shows_empty_states(self, mock_get):
        mock_get.side_effect = _by_url({"/stats": {"total_edits": 0}})
        response = self.client.get("/")
        self.assertContains(response, "No edit activity recorded yet")
        self.assertContains(response, "No conflicts detected yet")


class HistoryViewTests(SimpleTestCase):
    @patch("leaderboard.views.requests.get")
    def test_renders_events_with_link_and_formatted_timestamp(self, mock_get):
        mock_get.return_value = _json_response([
            {
                "wiki": "enwiki",
                "title": "Some_Article",
                "score": 8.0,
                "revert_count": 2,
                "editor_count": 2,
                "trigger_editor": "alice",
                "ts": 1700000000.0,
            }
        ])

        response = self.client.get("/history/")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Some_Article")
        self.assertContains(response, 'href="https://en.wikipedia.org/wiki/Some_Article"')
        self.assertContains(response, "alice")
        self.assertNotContains(response, "1700000000.0")
