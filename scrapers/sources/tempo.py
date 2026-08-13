"""
tempo.py — Scraper for Tempo.co

URL discovery strategy:
  Tempo article URLs end with a numeric ID: /category/slug-1234567
  We scan all <a> tags and keep only those matching this pattern.
  This is robust to layout/class changes.

  Note: nasional.tempo.co redirects to www.tempo.co, so we use
  www.tempo.co/{category} for national/political sections directly.
"""

import logging
import re
from typing import Optional
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from utils.base_scraper import BaseScraper, NewsArticle

logger = logging.getLogger(__name__)


class TempoScraper(BaseScraper):

    SOURCE_NAME = "tempo"
    BASE_URL = "https://www.tempo.co"

    # Use working section URLs — nasional.tempo.co redirects to www.tempo.co
    SECTIONS = [
        ("https://www.tempo.co/politik", "national"),
        ("https://www.tempo.co/hukum-dan-kriminal", "national"),
        ("https://bisnis.tempo.co/", "finance"),
        ("https://tekno.tempo.co/", "tech"),
    ]

    # Tempo article URLs end with a numeric ID of 6+ digits
    ARTICLE_URL_PATTERN = re.compile(r"-\d{6,}$")

    def get_article_urls(self) -> list[str]:
        all_urls = []

        for section_url, section_name in self.SECTIONS:
            try:
                response = self._get(section_url)
                soup = BeautifulSoup(response.text, "html.parser")

                section_urls = []
                for a in soup.find_all("a", href=True):
                    href = a["href"]
                    # Make relative URLs absolute
                    if href.startswith("/"):
                        href = urljoin(self.BASE_URL, href)
                    # Keep only tempo.co article links matching the ID pattern
                    if "tempo.co" in href and self.ARTICLE_URL_PATTERN.search(href):
                        section_urls.append(href)

                logger.info(f"  {section_name}: found {len(section_urls)} URLs")
                all_urls.extend(section_urls)

            except Exception as e:
                logger.error(f"Failed to get Tempo URLs from {section_url}: {e}")

        seen = set()
        return [u for u in all_urls if not (u in seen or seen.add(u))]

    def parse_article(self, url: str) -> Optional[NewsArticle]:
        try:
            response = self._get(url)
            soup = BeautifulSoup(response.text, "html.parser")

            # ── Title ──
            title_tag = (
                soup.find("h1", class_="title") or
                soup.find("h1", class_=re.compile(r"title|headline", re.I)) or
                soup.find("h1")
            )
            if not title_tag:
                return None
            title = title_tag.get_text(strip=True)

            # ── Body ──
            body_div = (
                soup.find("div", class_="detail-text") or
                soup.find("div", id="isi") or
                soup.find("div", class_=re.compile(r"detail|content|article-body", re.I))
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

            # ── Date — try <time> first (most reliable), then text patterns ──
            time_tag = soup.find("time")
            published_at = None
            if time_tag:
                published_at = time_tag.get("datetime") or time_tag.get_text(strip=True)
            else:
                date_tag = (
                    soup.find("span", class_="date") or
                    soup.find("div", class_=re.compile(r"date|time|published", re.I))
                )
                published_at = date_tag.get_text(strip=True) if date_tag else None

            # ── Author ──
            author_tag = (
                soup.find("span", class_="author") or
                soup.find("a", href=re.compile(r"/penulis/|/author/")) or
                soup.find("div", class_=re.compile(r"author", re.I))
            )
            author = author_tag.get_text(strip=True) if author_tag else None

            # ── Tags ──
            tag_container = soup.find("div", class_="tags")
            tags = [a.get_text(strip=True) for a in tag_container.find_all("a")] if tag_container else []

            # ── Image ──
            img_tag = soup.find("img", class_="main-img")
            if not img_tag:
                figure = soup.find("figure", class_=re.compile(r"detail|main|hero", re.I))
                img_tag = figure.find("img") if figure else None
            image_url = img_tag.get("src") if img_tag else None

            # ── Section from URL ──
            section = "national"
            if "bisnis.tempo" in url:
                section = "finance"
            elif "tekno.tempo" in url:
                section = "tech"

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
            logger.warning(f"Failed to parse Tempo {url}: {e}")
            return None
