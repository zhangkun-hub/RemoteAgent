import re
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from backend.main import FRONTEND_DIR, app


def _parse_css_variables(css: str, selector: str) -> dict[str, str]:
    match = re.search(
        rf"^{re.escape(selector)}\s*\{{(?P<body>.*?)^\}}",
        css,
        flags=re.MULTILINE | re.DOTALL,
    )
    assert match is not None, f"Missing CSS block: {selector}"
    return {
        name: value.strip()
        for name, value in re.findall(
            r"--([a-z0-9-]+)\s*:\s*([^;]+);",
            match.group("body"),
        )
    }


def _relative_luminance(color: str) -> float:
    channels = [
        int(color[index : index + 2], 16) / 255
        for index in (1, 3, 5)
    ]
    linear = [
        value / 12.92
        if value <= 0.04045
        else ((value + 0.055) / 1.055) ** 2.4
        for value in channels
    ]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _contrast_ratio(foreground: str, background: str) -> float:
    lighter, darker = sorted(
        (_relative_luminance(foreground), _relative_luminance(background)),
        reverse=True,
    )
    return (lighter + 0.05) / (darker + 0.05)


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
    assert '<script src="/static/js/preferences.js"></script>' in html
    assert '<script src="/static/app.js" defer></script>' in html


@pytest.mark.asyncio
async def test_homepage_has_no_inline_scripts_or_styles():
    response = await _get("/")
    html = response.text

    script_tags = re.findall(r"<script\b[^>]*>", html, flags=re.IGNORECASE)
    assert script_tags == [
        '<script src="/static/js/preferences.js">',
        '<script src="/static/app.js" defer>',
    ]
    preferences_position = html.index("/static/js/preferences.js")
    stylesheet_position = html.index("/static/styles.css")
    application_position = html.index("/static/app.js")
    assert preferences_position < stylesheet_position < application_position
    assert re.search(r"<style\b", html, flags=re.IGNORECASE) is None
    assert re.search(r"\sstyle\s*=", html, flags=re.IGNORECASE) is None
    assert re.search(r"\son[a-z]+\s*=", html, flags=re.IGNORECASE) is None
    assert "javascript:" not in html.lower()


@pytest.mark.asyncio
async def test_header_exposes_native_three_mode_theme_selector():
    response = await _get("/")
    html = response.text

    assert '<select id="theme-select" aria-label="主题">' in html
    assert re.findall(
        r'<option value="(system|light|dark)">',
        html,
    ) == ["system", "light", "dark"]


@pytest.mark.asyncio
async def test_static_assets_have_correct_content_types():
    css = await _get("/static/styles.css")
    script = await _get("/static/app.js")
    preferences = await _get("/static/js/preferences.js")

    assert css.status_code == 200
    assert css.headers["content-type"].split(";")[0] == "text/css"
    assert script.status_code == 200
    assert script.headers["content-type"].split(";")[0] in {
        "text/javascript",
        "application/javascript",
    }
    assert preferences.status_code == 200
    assert preferences.headers["content-type"].split(";")[0] in {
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


def test_theme_tokens_and_actual_component_contrasts_are_accessible():
    css = (Path(FRONTEND_DIR) / "styles.css").read_text(encoding="utf-8")
    light = _parse_css_variables(css, ":root")
    dark = _parse_css_variables(css, ':root[data-theme="dark"]')

    required_pairs = [
        ("color-on-primary", "color-primary", 4.5),
        ("color-on-primary", "color-primary-hover", 4.5),
        ("color-on-success", "color-success-action", 4.5),
        ("color-on-success", "color-success-action-hover", 4.5),
        ("color-on-danger", "color-danger-action", 4.5),
        ("color-text", "color-surface", 4.5),
        ("color-text-muted", "color-surface", 4.5),
        ("color-info-foreground", "color-info-surface", 4.5),
        ("color-success-foreground", "color-success-surface", 4.5),
        ("color-warning-foreground", "color-warning-surface", 4.5),
        ("color-danger-foreground", "color-danger-surface", 4.5),
        ("color-control-border", "color-surface", 3.0),
        ("color-focus", "color-canvas", 3.0),
    ]

    for theme_name, tokens in (("light", light), ("dark", dark)):
        for foreground, background, minimum in required_pairs:
            ratio = _contrast_ratio(tokens[foreground], tokens[background])
            assert ratio >= minimum, (
                f"{theme_name} contrast too low: "
                f"{foreground}/{background}={ratio:.2f}"
            )

    primary_button = re.search(
        r"\.primary-button\s*\{(?P<body>[^}]+)\}",
        css,
        flags=re.DOTALL,
    )
    approve_button = re.search(
        r"\.approve-button\s*\{(?P<body>[^}]+)\}",
        css,
        flags=re.DOTALL,
    )
    assert primary_button is not None
    assert approve_button is not None
    assert "color: var(--color-on-primary);" in primary_button.group("body")
    assert "background: var(--color-primary);" in primary_button.group("body")
    assert "color: var(--color-on-success);" in approve_button.group("body")
    assert "background: var(--color-success-action);" in approve_button.group(
        "body"
    )

    for status in (
        "queued",
        "running",
        "succeeded",
        "pending_approval",
        "failed",
        "cancelled",
    ):
        assert f'.status-badge[data-status="{status}"]' in css
    assert "background: var(--color-success-surface);" in css
    assert "background: var(--color-warning-surface);" in css
    assert "background: var(--color-danger-surface);" in css
    assert "background: var(--color-info-surface);" in css
    assert "border: 1px solid var(--color-control-border);" in css


def test_styles_have_system_fallback_and_reduced_motion():
    css = (Path(FRONTEND_DIR) / "styles.css").read_text(encoding="utf-8")
    dark = _parse_css_variables(css, ':root[data-theme="dark"]')
    fallback_match = re.search(
        r":root:not\(\[data-theme\]\)\s*\{(?P<body>.*?)\n  \}",
        css,
        flags=re.DOTALL,
    )
    assert fallback_match is not None
    fallback = {
        name: value.strip()
        for name, value in re.findall(
            r"--([a-z0-9-]+)\s*:\s*([^;]+);",
            fallback_match.group("body"),
        )
    }
    for name in (
        "color-canvas",
        "color-surface",
        "color-text",
        "color-text-muted",
        "color-primary",
        "color-success-action",
        "color-danger-action",
        "color-focus",
        "shadow-card",
    ):
        assert fallback[name] == dark[name]

    assert "@media (prefers-color-scheme: dark)" in css
    assert ':root:not([data-theme])' in css
    assert "@media (prefers-reduced-motion: reduce)" in css
    assert "animation-duration: 0.01ms !important;" in css
    assert "transition-duration: 0.01ms !important;" in css


def test_theme_control_layout_can_wrap_without_fixed_mobile_widths():
    css = (Path(FRONTEND_DIR) / "styles.css").read_text(encoding="utf-8")
    header = re.search(
        r"\.app-header\s*\{(?P<body>[^}]+)\}",
        css,
        flags=re.DOTALL,
    )
    theme_select = re.search(
        r"\.theme-control select\s*\{(?P<body>[^}]+)\}",
        css,
        flags=re.DOTALL,
    )
    assert header is not None
    assert theme_select is not None
    assert "flex-wrap: wrap;" in header.group("body")
    assert "width: auto;" in theme_select.group("body")
    assert "min-height: var(--control-height);" in theme_select.group("body")
    assert "min-width: 320px;" in css
    assert "@media (min-width: 768px)" in css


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
