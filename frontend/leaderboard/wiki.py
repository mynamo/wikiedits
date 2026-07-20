"""Helpers to turn a stored ``wiki:title`` article id into a human title and a
link back to the real article on Wikipedia/Wikimedia."""

from urllib.parse import quote

# Projects whose host doesn't follow the simple "<lang>wiki -> <lang>.wikipedia.org"
# rule. We only process enwiki by default, but keep a few common ones for safety.
WIKI_HOSTS = {
    "commonswiki": "commons.wikimedia.org",
    "wikidatawiki": "www.wikidata.org",
    "metawiki": "meta.wikimedia.org",
    "specieswiki": "species.wikimedia.org",
}


def split_article(article):
    """'enwiki:Talk:Leo Frank' -> ('enwiki', 'Talk:Leo Frank').

    Split on the FIRST colon only — titles themselves can contain colons
    (namespaces like 'Talk:' or 'Wikipedia:')."""
    wiki, _, title = article.partition(":")
    return wiki, title


def wiki_host(wiki):
    host = WIKI_HOSTS.get(wiki)
    if host:
        return host
    if wiki.endswith("wiki"):
        return f"{wiki[:-len('wiki')]}.wikipedia.org"
    return None


def wiki_url(article):
    """Best-effort URL to the article, or None if we can't map the wiki."""
    wiki, title = split_article(article)
    host = wiki_host(wiki)
    if not host or not title:
        return None
    slug = quote(title.replace(" ", "_"), safe="/:()_,'")
    return f"https://{host}/wiki/{slug}"


def article_title(article):
    """Display title without the wiki prefix ('Talk:Leo Frank')."""
    _, title = split_article(article)
    return title or article
