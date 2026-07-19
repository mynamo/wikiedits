from unittest.mock import Mock, patch

import requests
from django.test import SimpleTestCase


class IndexViewTests(SimpleTestCase):
    @patch("leaderboard.views.requests.get")
    def test_renders_leaderboard_rows(self, mock_get):
        mock_get.return_value = Mock(
            status_code=200,
            json=lambda: [{"article": "enwiki:Some_Article", "score": 8.0}],
        )
        mock_get.return_value.raise_for_status = lambda: None

        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "enwiki:Some_Article")
        self.assertContains(response, "8.0")

    @patch("leaderboard.views.requests.get")
    def test_shows_error_when_api_unreachable(self, mock_get):
        mock_get.side_effect = requests.ConnectionError("connection refused")

        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Could not reach the API")

    @patch("leaderboard.views.requests.get")
    def test_shows_empty_state_when_no_conflicts(self, mock_get):
        mock_get.return_value = Mock(status_code=200, json=lambda: [])
        mock_get.return_value.raise_for_status = lambda: None

        response = self.client.get("/")

        self.assertContains(response, "No conflict data yet")


class HistoryViewTests(SimpleTestCase):
    @patch("leaderboard.views.requests.get")
    def test_renders_events_with_formatted_timestamp(self, mock_get):
        mock_get.return_value = Mock(
            status_code=200,
            json=lambda: [
                {
                    "wiki": "enwiki",
                    "title": "Some_Article",
                    "score": 8.0,
                    "revert_count": 2,
                    "editor_count": 2,
                    "trigger_editor": "alice",
                    "ts": 1700000000.0,
                }
            ],
        )
        mock_get.return_value.raise_for_status = lambda: None

        response = self.client.get("/history/")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "enwiki:Some_Article")
        self.assertContains(response, "alice")
        self.assertNotContains(response, "1700000000.0")
