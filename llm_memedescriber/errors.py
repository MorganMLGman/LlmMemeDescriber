"""Exception handlers: JSON for API-style requests, the HTML error page for browsers."""
import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from .routes.deps import templates

logger = logging.getLogger(__name__)


def is_api_request(request: Request) -> bool:
    """True when the caller expects JSON rather than an HTML page."""
    path = request.url.path
    return (
        path.startswith(("/api", "/memes", "/auth"))
        or "application/json" in request.headers.get("accept", "")
    )


def _respond(request: Request, status_code: int, api_detail, page_detail):
    # exc.headers (e.g. WWW-Authenticate: Basic) are deliberately not forwarded: the UI's fetch() calls would
    # make the browser pop a Basic Auth dialog instead of redirecting to the login form.
    if is_api_request(request):
        return JSONResponse(status_code=status_code, content={"detail": api_detail})
    return templates.TemplateResponse(
        "error.html", {"request": request, "status_code": status_code, "detail": page_detail}, status_code=status_code)


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        return _respond(request, exc.status_code, exc.detail, exc.detail)

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return _respond(request, 422, str(exc), "Invalid request data.")

    @app.exception_handler(Exception)
    async def general_exception_handler(request: Request, exc: Exception):
        logger.exception(f"Unhandled exception: {exc}")
        return _respond(request, 500, "Internal Server Error", "An unexpected error occurred. Please check logs.")
