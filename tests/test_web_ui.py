import re

import pytest
from httpx import ASGITransport, AsyncClient

from backend.main import app


async def _get(path: str):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        return await client.get(path)


@pytest.mark.asyncio
async def test_homepage_returns_html_and_references_self_hosted_assets():
    response = await _get("/")

    assert response.status_code == 200
    assert response.headers["content-type"].split(";")[0] == "text/html"
    html = response.text
    assert '<link rel="stylesheet" href="/static/styles.css">' in html
    assert '<script src="/static/app.js" defer></script>' in html


@pytest.mark.asyncio
async def test_homepage_has_no_inline_scripts_or_styles():
    response = await _get("/")
    html = response.text

    script_tags = re.findall(r"<script\b[^>]*>", html, flags=re.IGNORECASE)
    assert script_tags
    assert all('src="/static/app.js"' in tag for tag in script_tags)
    assert re.search(r"<style\b", html, flags=re.IGNORECASE) is None
    assert re.search(r"\sstyle\s*=", html, flags=re.IGNORECASE) is None


@pytest.mark.asyncio
async def test_static_assets_have_correct_content_types():
    css = await _get("/static/styles.css")
    script = await _get("/static/app.js")

    assert css.status_code == 200
    assert css.headers["content-type"].split(";")[0] == "text/css"
    assert script.status_code == 200
    assert script.headers["content-type"].split(";")[0] in {
        "text/javascript",
        "application/javascript",
    }


@pytest.mark.asyncio
async def test_homepage_security_headers_are_strict():
    response = await _get("/")

    csp = response.headers["content-security-policy"]
    required_directives = {
        "default-src 'self'",
        "script-src 'self'",
        "style-src 'self'",
        "img-src 'self'",
        "connect-src 'self'",
        "object-src 'none'",
        "base-uri 'none'",
        "frame-ancestors 'none'",
    }
    assert all(directive in csp for directive in required_directives)
    assert "unsafe-inline" not in csp
    assert "unsafe-eval" not in csp
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.asyncio
async def test_missing_static_asset_returns_not_found():
    response = await _get("/static/does-not-exist.js")

    assert response.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    [
        "/static/%2e%2e/backend/main.py",
        "/static/..%2Fbackend%2Fmain.py",
    ],
)
async def test_static_mount_cannot_escape_frontend_directory(path: str):
    response = await _get(path)

    assert response.status_code == 404
    assert "FastAPI application entry point" not in response.text


@pytest.mark.asyncio
async def test_existing_health_and_api_routes_are_not_shadowed():
    health = await _get("/health")
    api_wrong_method = await _get("/api/auth/login")

    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert api_wrong_method.status_code == 405
    assert "/api/projects" in app.openapi()["paths"]
