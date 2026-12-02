"""FastAPI application entrypoint (`uvicorn llm_memedescriber.app:app`)."""
import os

from fastapi import Depends, FastAPI
from fastapi.staticfiles import StaticFiles

from .errors import register_exception_handlers
from .lifespan import lifespan
from .middleware import install_middleware
from .routes import auth_routes, dedup, memes, sharing, system, tokens, ui
from .routes.deps import get_settings, limiter, verify_csrf

settings = get_settings()

app = FastAPI(title="llm_memedescriber", description="Meme describing service", version="0.0.1", lifespan=lifespan)
app.state.limiter = limiter
register_exception_handlers(app)

static_dir = os.path.join(os.path.dirname(__file__), 'static')
if os.path.isdir(static_dir):
    app.mount('/static', StaticFiles(directory=static_dir), name='static')

install_middleware(app, settings)

# Order matters: dedup's static /memes/* paths must be registered before memes' /memes/{filename}.
for module in (ui, auth_routes, tokens, system, dedup, sharing, memes):
    app.include_router(module.router, dependencies=[Depends(verify_csrf)])
