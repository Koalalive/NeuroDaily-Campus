from datetime import date
from unittest.mock import Mock, patch
import unittest

from neurodaily.config import DEFAULT_CONFIG
from neurodaily.models import Item
from neurodaily.search import compile_search
from neurodaily.sources import conferences, google_news
from neurodaily.sources.http import parse_date_any


class ScholarConferenceNewsTests(unittest.TestCase):
    def setUp(self):
        # The dated feed samples and bundled calendar must not expire as CI ages.
        self.today = date(2026, 11, 24)
        for source in (conferences, google_news):
            clock = patch.object(source, "date", wraps=date)
            clock.start().today.return_value = self.today
            self.addCleanup(clock.stop)

    def test_author_tracking_combines_with_topic(self):
        plan = compile_search({"query": "depression", "authors": ["Nolan Williams"],
                               "author_mode": "intersect"})
        self.assertIn('AU="Nolan Williams"', plan.expression)
        paper = Item("Paper", authors=["Nolan Williams"], summary="depression")
        self.assertEqual(plan.match(paper).status, "match")
        other = Item("Paper", authors=["Someone Else"], summary="depression")
        self.assertNotEqual(plan.match(other).status, "match")

    def test_conference_calendar_has_upcoming_items(self):
        cfg = DEFAULT_CONFIG()
        cfg.sources["conferences"] = {"enabled": True, "max_results": 50}
        items = conferences.fetch(cfg)
        self.assertTrue(items)
        self.assertTrue(all(item.kind == "conference" for item in items))
        self.assertTrue(any(date.fromisoformat(item.date) >= self.today for item in items))

    def test_source_date_without_time_is_not_reduced_to_the_day_number(self):
        self.assertEqual(parse_date_any("3 Nov 2026"), "2026-11-03")
        self.assertEqual(parse_date_any("23 Nov 2026"), "2026-11-23")
        self.assertEqual(parse_date_any("2026-11-23T11:02:00Z"), "2026-11-23")

    def test_google_news_keeps_only_dates_inside_the_requested_window(self):
        cfg = DEFAULT_CONFIG()
        cfg.sources["google_news_zh"] = {"lookback_days": 2}
        items = "".join(
            f"<item><title>Day {day}</title><link>https://example.test/{day}</link>"
            f"<pubDate>{day} Nov 2026 00:00:00 GMT</pubDate></item>"
            for day in (21, 22, 24, 25)
        )
        feed = f'<rss version="2.0"><channel>{items}</channel></rss>'.encode()
        with patch.object(google_news, "get", return_value=Mock(content=feed)):
            self.assertEqual([item.title for item in google_news.fetch(cfg)], ["Day 24", "Day 22"])

    def test_rss_dates_handle_empty_publication_and_prefer_publication_to_updates(self):
        from neurodaily.sources.generic import _entry_date

        self.assertEqual(_entry_date({"published": "", "updated": "2026-11-24"}), "2026-11-24")
        self.assertEqual(_entry_date({"published": "2026-11-22", "updated": "2026-11-24"}), "2026-11-22")

    def test_google_news_uses_fallback_when_primary_returns_html(self):
        cfg = DEFAULT_CONFIG()
        cfg.sources["google_news_zh"] = {"fallback_feeds": ["https://example.test/feed"]}
        feed = b"""<rss version="2.0"><channel><item><title>Brain update</title>
        <link>https://example.test/report</link><pubDate>23 Nov 2026</pubDate></item></channel></rss>"""
        responses = [Mock(content=b"<html>Temporarily unavailable</html>"), Mock(content=feed)]
        with patch.object(google_news, "get", side_effect=responses) as get:
            items = google_news.fetch(cfg)
        self.assertEqual([item.title for item in items], ["Brain update"])
        self.assertTrue(items[0].extra["fallback"])
        self.assertTrue(get.call_args.kwargs["untrusted_url"])

    def test_google_news_falls_back_to_public_neuroscience_rss(self):
        feed = b"""<rss version="2.0"><channel><title>Fallback</title>
        <item><title>Brain circuit discovery</title><link>https://example.test/fallback</link>
        <pubDate>Mon, 23 Nov 2026 00:00:00 GMT</pubDate><description>Neuroscience summary</description>
        </item></channel></rss>"""
        response = Mock()
        response.content = feed
        cfg = DEFAULT_CONFIG()
        cfg.sources["google_news_zh"] = {"enabled": True, "max_results": 10, "lookback_days": 30}
        with patch("neurodaily.sources.google_news.get", side_effect=[None, response, response, response]) as get:
            items = google_news.fetch(cfg)
        self.assertEqual(items[0].title, "Brain circuit discovery")
        self.assertTrue(items[0].extra["fallback"])
        self.assertGreaterEqual(get.call_count, 2)

    def test_fallback_keeps_the_custom_topic_instead_of_default_brain_news(self):
        cfg = DEFAULT_CONFIG()
        cfg.profile = "oncology"
        cfg.disciplines = []
        cfg.global_keywords = ["oncology"]
        self.assertEqual(google_news._profile_query(cfg, cfg.source_opts("google_news_zh")), "(oncology)")
        cfg.sources["google_news_zh"] = {"query": "肿瘤 OR 癌症"}
        feed = """<rss version="2.0"><channel>
        <item><title>神经科学快讯</title><link>https://example.test/1</link></item>
        <item><title>肿瘤研究动态</title><link>https://example.test/2</link></item>
        <item><title>Oncology research</title><link>https://example.test/3</link></item>
        </channel></rss>""".encode()
        with patch.object(google_news, "get", side_effect=[None] + [Mock(content=feed)] * 2):
            self.assertEqual([item.title for item in google_news.fetch(cfg)],
                             ["肿瘤研究动态", "Oncology research"])

    def test_google_news_chinese_source_parses_rss(self):
        response = Mock()
        response.content = b'''<rss version="2.0"><channel><title>Google News</title>
        <item><title>Brain news - Example</title><link>https://example.test/a</link>
        <pubDate>Mon, 23 Nov 2026 00:00:00 GMT</pubDate><description>Summary</description>
        <source url="https://example.test">Example</source></item></channel></rss>'''
        cfg = DEFAULT_CONFIG()
        cfg.sources["google_news_zh"] = {"enabled": True, "max_results": 10, "lookback_days": 30}
        with patch("neurodaily.sources.google_news.get", return_value=response):
            items = google_news.fetch(cfg)
        self.assertEqual(items[0].title, "Brain news")
        self.assertEqual(items[0].source, "google_news_zh")


if __name__ == "__main__":
    unittest.main()
