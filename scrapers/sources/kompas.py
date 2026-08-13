"""
kompas.py — Scraper for Kompas.com

URL discovery strategy:
  Instead of relying on CSS class names (which change with site redesigns),
  we scan all <a> tags and filter by href pattern. Kompas article URLs always
  contain "/read/" followed by a date path:
    https://www.kompas.com/tren/read/2024/01/15/...
    https://tekno.kompas.com/read/2024/01/15/...
  This pattern is stable even when page layout changes.
"""

import logging
import re
from typing import Optional
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from utils.base_scraper import BaseScraper, NewsArticle

logger = logging.getLogger(__name__)


class KompasScraper(BaseScraper):

    SOURCE_NAME = "kompas"
    BASE_URL = "https://www.kompas.com"

    # Section index pages — use root URLs, not /indeks (which 404s)
    SECTIONS = [
        ("https://www.kompas.com/tren/", "trending"),
        ("https://money.kompas.com/", "finance"),
        ("https://tekno.kompas.com/", "tech"),
        ("https://regional.kompas.com/", "regional"),
    ]

    # Article URLs always contain /read/ followed by a date
    ARTICLE_URL_PATTERN = re.compile(r"/read/\d{4}/\d{2}/\d{2}/")

    def get_article_urls(self) -> list[str]:
        all_urls = []

        for section_url, section_name in self.SECTIONS:
            try:
                response = self._get(section_url)
                soup = BeautifulSoup(response.text, "html.parser")

                # Find all <a> tags whose href matches the Kompas article pattern.
                # This is resilient to layout changes — we match on URL structure,
                # not on CSS class names that can change any time.
                section_urls = []
                for a in soup.find_all("a", href=True):
                    href = a["href"]
                    # Make relative URLs absolute
                    if not href.startswith("http"):
                        href = urljoin(section_url, href)
                    if self.ARTICLE_URL_PATTERN.search(href) and "kompas.com" in href:
                        section_urls.append(href)

                logger.info(f"  {section_name}: found {len(section_urls)} URLs")
                all_urls.extend(section_urls)

            except Exception as e:
                logger.error(f"Failed to get Kompas URLs from {section_url}: {e}")
                continue

        # Deduplicate preserving order
        seen = set()
        return [u for u in all_urls if not (u in seen or seen.add(u))]

    def parse_article(self, url: str) -> Optional[NewsArticle]:
        try:
            response = self._get(url)
            soup = BeautifulSoup(response.text, "html.parser")

            # ── Title — try known classes then fall back to first h1 ──
            title_tag = (
                soup.find("h1", class_="read__title") or
                soup.find("h1", class_="headline__title") or
                soup.find("h1")
            )
            if not title_tag:
                return None
            title = title_tag.get_text(strip=True)

            # ── Body — try known classes then any large <div> with <p> tags ──
            body_div = (
                soup.find("div", class_="read__content") or
                soup.find("div", class_="article__content") or
                soup.find("div", class_=re.compile(r"content|body|article", re.I))
            )
            if not body_div:
                return None

            paragraphs = [
                p.get_text(strip=True)
                for p in body_div.find_all("p")
                if len(p.get_text(strip=True)) > 30
            ]
            body = "\n\n".join(paragraphs)

            if len(body) < 100:
                return None

            # ── Date — <time datetime="..."> is standard on Kompas ──
            time_tag = soup.find("time")
            published_at = None
            if time_tag:
                published_at = time_tag.get("datetime") or time_tag.get_text(strip=True)

            # ── Author ──
            author_tag = (
                soup.find("div", class_="read__author") or
                soup.find("span", class_="author__name") or
                soup.find("a", href=re.compile(r"/penulis/|/author/"))
            )
            author = author_tag.get_text(strip=True) if author_tag else None

            # ── Tags ──
            tag_container = soup.find("div", class_="tag__article")
            tags = [a.get_text(strip=True) for a in tag_container.find_all("a")] if tag_container else []

            # ── Image ──
            img_tag = soup.find("img", class_="photo__image") or soup.find("figure", {"itemprop": "image"})
            if isinstance(img_tag, BeautifulSoup.__class__) and img_tag.name == "figure":
                img_tag = img_tag.find("img")
            image_url = img_tag.get("src") if img_tag else None

            # ── Section from URL ──
            section = "news"
            if "money.kompas" in url:
                section = "finance"
            elif "tekno.kompas" in url:
                section = "tech"
            elif "regional.kompas" in url:
                section = "regional"
            elif "/tren/" in url:
                section = "trending"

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
            logger.warning(f"Failed to parse Kompas {url}: {e}")
            return None
