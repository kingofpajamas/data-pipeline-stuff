"""
main.py — FastAPI application entry point.

FastAPI vs Spring Boot mapping (for your reference):
  FastAPI app        ↔  Spring Boot Application
  @app.get("/path")  ↔  @GetMapping("/path")
  Depends(fn)        ↔  @Autowired / constructor injection
  Pydantic model     ↔  DTO / record class
  APIRouter          ↔  @RestController
  lifespan context   ↔  @PostConstruct / ApplicationRunner
  HTTPException      ↔  ResponseStatusException

FastAPI is built on:
  Starlette:  the ASGI web framework (handles HTTP routing, middleware)
  Pydantic:   data validation and serialisation (like Bean Validation + Jackson)
  Uvicorn:    the ASGI server (like Tomcat/Netty)
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from routers import articles, sources, stats


# ── Lifespan (startup/shutdown hooks) ────────────────────────────────
# asynccontextmanager turns a generator function into a context manager.
# Code before "yield" runs at startup, code after "yield" runs at shutdown.
# This replaces the deprecated @app.on_event("startup") pattern.

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    print("Starting Indonesian News Pipeline API...")
    yield
    # Shutdown
    print("Shutting down API...")


# ── App instance ──────────────────────────────────────────────────────

app = FastAPI(
    title="Indonesian News Pipeline API",
    description=(
        "REST API for querying scraped and transformed news data "
        "from the Indonesian News Data Pipeline."
    ),
    version="1.0.0",
    lifespan=lifespan,
    # docs_url="/docs"    → Swagger UI (auto-generated, interactive)
    # redoc_url="/redoc"  → ReDoc UI (alternative docs format)
    # Both are enabled by default. Visit http://localhost:8000/docs
)


# ── CORS Middleware ───────────────────────────────────────────────────
# CORS = Cross-Origin Resource Sharing.
# Browsers block frontend JS from calling a different domain/port unless
# the server explicitly allows it via CORS headers.
# Our React frontend (port 3000) calls our API (port 8000) → different ports
# → CORS headers needed.
#
# In production, restrict allow_origins to your actual frontend domain.

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],        # Allow all origins in development
    allow_credentials=True,
    allow_methods=["*"],        # Allow GET, POST, PUT, DELETE, etc.
    allow_headers=["*"],
)


# ── Routers ───────────────────────────────────────────────────────────
# APIRouter groups related endpoints, similar to @RestController.
# include_router() registers all routes from a router into the main app.
# prefix="/api/v1/..." adds the prefix to all routes in that router.

app.include_router(articles.router, prefix="/api/v1/articles", tags=["articles"])
app.include_router(sources.router,  prefix="/api/v1/sources",  tags=["sources"])
app.include_router(stats.router,    prefix="/api/v1/stats",    tags=["stats"])


# ── Health check ──────────────────────────────────────────────────────
# Always include a health endpoint — used by Docker health checks,
# load balancers, and Kubernetes readiness probes.

@app.get("/health", tags=["system"])
async def health_check():
    return {"status": "ok", "service": "data-pipeline-api"}


@app.get("/", tags=["system"])
async def root():
    return {
        "message": "Indonesian News Pipeline API",
        "docs": "/docs",
        "health": "/health",
    }
