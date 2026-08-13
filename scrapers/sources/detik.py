"""
detik.py — Scraper for Detik.com

Detik is one of Indonesia's highest-traffic news portals.
It serves mostly static HTML so requests + BeautifulSoup is enough.
No JavaScript rendering needed.

What this file teaches:
  - How to extend BaseScraper (like extending an abstract Spring service)
  - CSS selector patterns with BeautifulSoup
  - Handling messy real-world HTML (missing tags, malformed dates)
"""

import logging
from typing import Optional
from urllib.parse import urljoin

from bs4 import BeautifulSoup

# Relative import — we're inside the scrapers package.
# "from ..utils" means go up one level (sources → scrapers) then into utils/
from utils.base_scraper import BaseScraper, NewsArticle

logger = logging.getLogger(__name__)


class DetikScraper(BaseScraper):
    """
    Scraper for Detik.com news.

    Target sections scraped:
      - https://news.detik.com             (general news)
      - https://finance.detik.com          (business/finance)
      - https://inet.detik.com             (tech/internet)

    HTML structure of Detik article list (as of 2024):
      <article class="list-content__item">
        <a class="media__link" href="/path/to/article">
        <h3 class="media__title">Headline text</h3>
      </article>

    HTML structure of a Detik article page:
      <h1 class="detail__title">Article headline</h1>
      <div class="detail__body-text">  ← main content container
        <p>paragraph text</p>
      </div>
      <div class="detail__date">04 Jan 2024, 10:30 WIB</div>
    """

    SOURCE_NAME = "detik"
    BASE_URL = "https://www.detik.com"

    # Each entry: (section_url, section_label)
    # We scrape multiple sections so we get diverse article categories
    SECTIONS = [
        ("https://news.detik.com", "news"),
        ("https://finance.detik.com", "finance"),
        ("https://inet.detik.com", "tech"),
    ]

    def get_article_urls(self) -> list[str]:
        """
        Fetches listing pages for each section and extracts article URLs.

        Strategy:
          1. GET the section index page
          2. Parse HTML with BeautifulSoup
          3. Find all <a> tags matching the article link pattern
          4. Deduplicate with a set (same article can appear in multiple sections)
        """
        all_urls = []

        for section_url, section_name in self.SECTIONS:
            try:
                response = self._get(section_url)

                # BeautifulSoup(html_string, parser)
                # "html.parser" = Python's built-in parser (no extra install)
                # Alternative: "lxml" (faster, needs pip install lxml)
                soup = BeautifulSoup(response.text, "html.parser")

                # .find_all() returns a list of all matching tags.
                # CSS selector syntax: tag[attribute=value]
                # Here: find all <article> elements with class containing "list-content__item"
                articles = soup.find_all("article", class_=lambda c: c and "list-content__item" in c)

                section_urls = []
                for article in articles:
                    # .find() returns the FIRST matching tag, or None
                    link = article.find("a", class_="media__link")
                    if link and link.get("href"):
                        href = link["href"]
                        # urljoin handles relative vs absolute URLs correctly:
                        #   urljoin("https://news.detik.com", "/path") → "https://news.detik.com/path"
                        #   urljoin("https://news.detik.com", "https://...") → "https://..."
                        full_url = urljoin(section_url, href)
                        section_urls.append(full_url)

                logger.info(f"  {section_name}: found {len(section_urls)} URLs")
                all_urls.extend(section_urls)

            except Exception as e:
                logger.error(f"Failed to get URLs from {section_url}: {e}")
                continue

        # Deduplicate while preserving order
        seen = set()
        unique_urls = []
        for url in all_urls:
            if url not in seen:
                seen.add(url)
                unique_urls.append(url)

        return unique_urls

    def parse_article(self, url: str) -> Optional[NewsArticle]:
        """
        Fetches and parses a single Detik article page.

        Returns None if parsing fails — the base class scrape_all() loop
        handles None gracefully (skips and continues).

        BeautifulSoup methods used:
          .find(tag, attrs)     → first matching element
          .find_all(tag)        → all matching elements
          .get_text(strip=True) → extract text, strip whitespace
          .get("attr")          → get HTML attribute value safely (no KeyError)
        """
        try:
            response = self._get(url)
            soup = BeautifulSoup(response.text, "html.parser")

            # ── Title ──
            title_tag = soup.find("h1", class_="detail__title")
            if not title_tag:
                # Some pages (video, podcast) have different structure
                # Return None to skip rather than store garbage data
                logger.debug(f"No title found at {url}, skipping")
                return None
            title = title_tag.get_text(strip=True)

            # ── Body ──
            body_div = soup.find("div", class_="detail__body-text")
            if not body_div:
                return None

            # Extract text from all <p> tags inside the body div,
            # join with newlines. Some paragraphs contain ads/scripts — skip those.
            paragraphs = [
                p.get_text(strip=True)
                for p in body_div.find_all("p")
                if p.get_text(strip=True)  # skip empty paragraphs
            ]
            body = "\n\n".join(paragraphs)

            if len(body) < 100:
                # Too short to be a real article (probably a stub or paywall)
                return None

            # ── Date ──
            date_tag = soup.find("div", class_="detail__date")
            published_at = date_tag.get_text(strip=True) if date_tag else None

            # ── Author ──
            author_tag = soup.find("div", class_="detail__author")
            author = author_tag.get_text(strip=True) if author_tag else None

            # ── Tags ──
            tag_elements = soup.find_all("a", class_="tag")
            tags = [t.get_text(strip=True) for t in tag_elements]

            # ── Image ──
            img_tag = soup.find("img", class_="detail__media-image")
            image_url = img_tag.get("src") if img_tag else None

            # ── Determine section from URL ──
            section = "news"
            if "finance.detik.com" in url:
                section = "finance"
            elif "inet.detik.com" in url:
                section = "tech"

            # Construct and return the dataclass
            # Using keyword arguments (like a Java builder pattern)
            return NewsArticle(
                url=url,
                title=title,
                body=body,
                source=self.SOURCE_NAME,
                section=section,
                published_at=published_at,
                author=author,
                tags=tags,
                image_url=image_url,
            )

        except Exception as e:
            logger.warning(f"Failed to parse {url}: {e}")
            return None
