"""
base_scraper.py — Abstract base class for all scrapers.

Why have a base class?
  In Java/Spring you'd have a service interface + abstract class for shared logic.
  Same idea here. Every site-specific scraper (Detik, Kompas, Tempo) inherits
  this and only needs to implement the parsing logic — not retry, rate limiting,
  logging, or storage. DRY principle.

Python concepts used here:
  - ABC (Abstract Base Class): like a Java interface with some implementation
  - dataclass: like a Java record/POJO — auto-generates __init__, __repr__, etc.
  - @abstractmethod: forces subclasses to implement the method (like Java's abstract)
  - typing: Python's type hints, similar to Java generics
"""

import logging
import time
import random
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Optional
import os

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ── Data model ────────────────────────────────────────────────────────

@dataclass
class NewsArticle:
    """
    Represents one scraped article.

    @dataclass automatically generates:
      __init__(self, url, title, ...) 
      __repr__  (for logging/debugging)
      __eq__    (for comparison)

    field(default=None) is like having an optional constructor param in Java.
    field(default_factory=list) creates a NEW list per instance — not a shared
    class-level list (a classic Python gotcha).
    """
    url: str
    title: str
    body: str
    source: str                          # e.g. "detik", "kompas"
    section: str                         # e.g. "news", "finance", "tech"
    published_at: Optional[str] = None   # ISO-8601 string or None
    author: Optional[str] = None
    tags: list = field(default_factory=list)
    image_url: Optional[str] = None
    scraped_at: str = field(
        default_factory=lambda: datetime.utcnow().isoformat()
        # lambda: creates an anonymous function — called each time a new
        # NewsArticle is instantiated to get the current timestamp
    )
    ingestion_date: str = field(
        default_factory=lambda: datetime.utcnow().strftime("%Y-%m-%d")
    )

    def to_dict(self) -> dict:
        """Convert to plain dict for JSON serialisation."""
        return asdict(self)
        # asdict() recursively converts the dataclass and nested types to dicts


# ── Base scraper ──────────────────────────────────────────────────────

class BaseScraper(ABC):
    """
    Abstract base for all news scrapers.

    ABC = Abstract Base Class. You cannot instantiate this directly:
      BaseScraper()  →  TypeError

    Subclasses must implement:
      - get_article_urls()  : returns list of URLs to scrape
      - parse_article()     : parses one URL into a NewsArticle

    Provided for free (inherited):
      - _get()              : HTTP GET with retries + rate limiting
      - scrape_all()        : orchestrates the full scrape loop
      - _setup_session()    : configures requests.Session with retry policy
    """

    # Class-level constants — subclasses can override these as class attributes
    SOURCE_NAME: str = "unknown"
    BASE_URL: str = ""
    DEFAULT_SECTION: str = "general"

    def __init__(self, request_delay: float = 2.0, timeout: int = 15):
        """
        Args:
            request_delay: seconds to sleep between requests.
                           Prevents hammering the server (be polite).
            timeout:       seconds before an HTTP request gives up.
        """
        self.request_delay = request_delay
        self.timeout = timeout
        self.session = self._setup_session()

        # logging.getLogger(__name__) creates a logger named after the module.
        # __name__ resolves to e.g. "sources.detik" at runtime.
        # This lets you control log levels per module in airflow/logging config.
        self.logger = logging.getLogger(__name__)

    def _setup_session(self) -> requests.Session:
        """
        Creates an HTTP session with automatic retry logic.

        requests.Session:
          - Reuses the TCP connection across requests (faster, like a connection pool)
          - Shares headers, auth, and cookies across all requests

        Retry(total=3, ...):
          - Automatically retries on specific HTTP status codes
          - backoff_factor=1 means wait: 1s, 2s, 4s between retries (exponential)
          - status_forcelist: retry on these HTTP codes (429=rate limited, 5xx=server errors)

        HTTPAdapter:
          - Mounts the retry policy onto the session for both http:// and https://
        """
        session = requests.Session()

        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("http://", adapter)
        session.mount("https://", adapter)

        # Mimic a real browser to reduce blocking
        session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        })

        return session

    def _get(self, url: str) -> requests.Response:
        """
        Performs an HTTP GET with rate limiting and logging.

        Why random jitter on the delay?
          Sending requests at exactly 2.000s intervals looks robotic.
          Adding ±0.5s randomness makes the pattern less detectable.
        """
        # Add randomised jitter: delay ± 50%
        sleep_time = self.request_delay + random.uniform(
            -self.request_delay * 0.5,
             self.request_delay * 0.5
        )
        self.logger.debug(f"Sleeping {sleep_time:.2f}s before GET {url}")
        time.sleep(max(0, sleep_time))

        response = self.session.get(url, timeout=self.timeout)
        response.raise_for_status()
        # raise_for_status() raises requests.HTTPError for 4xx/5xx responses.
        # Equivalent to checking response.status_code >= 400 and throwing.
        return response

    @abstractmethod
    def get_article_urls(self) -> list[str]:
        """
        Return a list of article URLs to scrape.

        Implementations should:
          1. Fetch the index/listing page(s)
          2. Extract article URLs
          3. Return deduplicated list

        @abstractmethod means subclasses MUST implement this.
        Attempting to instantiate a subclass that doesn't → TypeError.
        """
        pass

    @abstractmethod
    def parse_article(self, url: str) -> Optional[NewsArticle]:
        """
        Fetch and parse one article URL into a NewsArticle.

        Should return None if the page can't be parsed (don't crash the loop).
        """
        pass

    def scrape_all(self) -> list[dict]:
        """
        Orchestrates the full scrape: get URLs → parse each → return dicts.

        Returns list[dict] (not list[NewsArticle]) because downstream code
        (JSON serialisation, Spark, Airflow XCom) all work with plain dicts.

        try/except inside the loop: one bad article doesn't stop the whole run.
        This is the 'poison pill' problem in data pipelines — never let one
        bad record kill the batch.
        """
        self.logger.info(f"Starting scrape for {self.SOURCE_NAME}")
        urls = self.get_article_urls()
        self.logger.info(f"Found {len(urls)} URLs to scrape")

        articles = []
        for i, url in enumerate(urls):
            try:
                article = self.parse_article(url)
                if article:
                    articles.append(article.to_dict())
                    self.logger.debug(f"[{i+1}/{len(urls)}] OK: {url}")
            except Exception as e:
                # Log the error but continue with the next URL
                self.logger.warning(f"[{i+1}/{len(urls)}] FAILED {url}: {e}")
                continue

        self.logger.info(
            f"Scrape complete: {len(articles)}/{len(urls)} articles collected"
        )
        return articles
