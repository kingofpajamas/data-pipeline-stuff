"""
schemas/article.py — Pydantic models for API request/response shapes.

Pydantic is FastAPI's data validation and serialisation library.
It's the equivalent of combining:
  - Jackson (JSON serialisation)
  - Bean Validation (javax.validation constraints)
  - DTOs / Record classes (typed data containers)

How it works:
  class ArticleResponse(BaseModel):
      title: str                  → required string field
      author: Optional[str]       → nullable field (can be None/null in JSON)
      tags: list[str] = []        → list with default empty list

  FastAPI automatically:
    - Deserialises JSON request bodies into these models
    - Validates all field types and constraints
    - Serialises response models back to JSON
    - Generates OpenAPI schema docs from the type annotations

  If validation fails → 422 Unprocessable Entity with field-level errors.
  Like @Valid + BindingResult but automatic.
"""

from typing import Optional
from pydantic import BaseModel, Field


class ArticleResponse(BaseModel):
    """
    Represents one article in API responses.

    Field(..., description="..."):
      ... = required (no default)
      description appears in Swagger docs
    Field(None, ...) → optional with None default
    """
    url:              str
    title:            str
    source:           str
    section:          str
    body:             Optional[str]     = None
    author:           Optional[str]     = None
    published_at:     Optional[str]     = None
    tags:             list[str]         = Field(default_factory=list)
    word_count:       Optional[int]     = None
    length_category:  Optional[str]     = None
    ingestion_date:   Optional[str]     = None

    class Config:
        # Pydantic v1 style config.
        # from_attributes=True (Pydantic v2) allows creating model from ORM objects.
        # For now our data comes from dicts so this isn't needed, but good practice.
        from_attributes = True


class ArticleListResponse(BaseModel):
    """Paginated list of articles."""
    articles: list[ArticleResponse]
    count:    int
    offset:   int
    limit:    int
