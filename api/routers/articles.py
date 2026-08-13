"""
routers/articles.py — Article query endpoints.

FastAPI routing works by decorating async functions with HTTP method decorators.
The function parameters are automatically parsed from:
  - Path params:   /articles/{article_id}  → def get_article(article_id: str)
  - Query params:  /articles?source=detik  → def list_articles(source: str = None)
  - Request body:  POST with JSON          → def create(..., body: ArticleCreate)

Pydantic handles validation automatically. If a required param is missing
or has the wrong type, FastAPI returns a 422 Unprocessable Entity with
a detailed error message — no manual validation code needed.

async def:
  FastAPI is async-first (built on asyncio).
  Use "async def" for I/O-bound operations (reading files, DB queries, HTTP calls).
  Use "def" for CPU-bound pure computation.
  For now our MinIO reads use boto3 (sync), so we run them in a thread pool
  via asyncio.to_thread() or just use regular def — FastAPI handles both.
"""

import os
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Depends

from services.data_service import DataService, get_data_service
from schemas.article import ArticleResponse, ArticleListResponse

# APIRouter is like @RestController — groups related endpoints
router = APIRouter()


@router.get("/", response_model=ArticleListResponse)
async def list_articles(
    source:   Optional[str] = Query(None, description="Filter by source: detik, kompas, tempo"),
    section:  Optional[str] = Query(None, description="Filter by section: news, finance, tech"),
    date:     Optional[str] = Query(None, description="Filter by ingestion date: YYYY-MM-DD"),
    limit:    int           = Query(50, ge=1, le=500, description="Max results"),
    offset:   int           = Query(0,  ge=0,         description="Pagination offset"),
    service:  DataService   = Depends(get_data_service),
    # Depends(get_data_service): FastAPI's dependency injection.
    # get_data_service is a factory function — FastAPI calls it and passes
    # the result as the 'service' parameter. Equivalent to @Autowired in Spring.
    # Multiple endpoints can declare the same dependency — FastAPI creates one
    # instance per request (or per scope, configurable).
):
    """
    List articles with optional filtering and pagination.

    Query params with defaults: ?source=detik&limit=20&offset=0
    ge=1 le=500: validation constraints (greater/equal, less/equal)
    FastAPI validates and returns 422 if violated.
    """
    articles = service.get_articles(
        source=source,
        section=section,
        date=date,
        limit=limit,
        offset=offset,
    )
    return ArticleListResponse(
        articles=articles,
        count=len(articles),
        offset=offset,
        limit=limit,
    )


@router.get("/search", response_model=ArticleListResponse)
async def search_articles(
    q:       str           = Query(..., min_length=2, description="Search query"),
    # Query(...) means required (no default). The "..." (Ellipsis) is Python's
    # way to mean "this parameter is required" in FastAPI/Pydantic.
    source:  Optional[str] = Query(None),
    limit:   int           = Query(20, ge=1, le=100),
    service: DataService   = Depends(get_data_service),
):
    """Full-text search across article titles and bodies."""
    articles = service.search_articles(query=q, source=source, limit=limit)
    return ArticleListResponse(articles=articles, count=len(articles), offset=0, limit=limit)


@router.get("/{article_id}", response_model=ArticleResponse)
async def get_article(
    article_id: str,
    service:    DataService = Depends(get_data_service),
):
    """
    Get a single article by ID (URL-encoded article URL used as ID).

    Path parameters are extracted from the URL template.
    article_id is automatically URL-decoded by FastAPI.
    """
    article = service.get_article_by_id(article_id)
    if not article:
        # HTTPException translates to HTTP 404 with JSON error body
        raise HTTPException(status_code=404, detail=f"Article not found: {article_id}")
    return article
