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


def _normalize_space(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip()


def _css_rules(css: str) -> list[tuple[str, str]]:
    return [
        (_normalize_space(selector), _normalize_space(declarations))
        for selector, declarations in re.findall(
            r"(?P<selector>[^{}]+)\{(?P<body>[^{}]*)\}",
            css,
        )
    ]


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
    assert (
        '<link rel="stylesheet" href="/static/styles.css?v=20261220-b2">'
        in html
    )
    assert (
        '<script src="/static/js/preferences.js?v=20261220-b2"></script>'
        in html
    )
    assert (
        '<script src="/static/app.js?v=20261220-b2" defer></script>'
        in html
    )


@pytest.mark.asyncio
async def test_homepage_has_no_inline_scripts_or_styles():
    response = await _get("/")
    html = response.text

    script_tags = re.findall(r"<script\b[^>]*>", html, flags=re.IGNORECASE)
    assert script_tags == [
        '<script src="/static/js/preferences.js?v=20261220-b2">',
        '<script src="/static/app.js?v=20261220-b2" defer>',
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
async def test_dual_navigation_dom_order_targets_and_semantics():
    response = await _get("/")
    html = response.text

    header_position = html.index('<header class="app-header">')
    sidebar_position = html.index('id="sidebar-nav"')
    main_position = html.index('<main id="app-content"')
    bottom_position = html.index('id="bottom-nav"')
    assert header_position < sidebar_position < main_position < bottom_position

    ids = re.findall(r'\bid="([^"]+)"', html)
    assert len(ids) == len(set(ids))
    assert ids.count("sidebar-nav") == 1
    assert ids.count("bottom-nav") == 1

    sidebar = re.search(
        r'<nav\s+id="sidebar-nav".*?</nav>',
        html,
        flags=re.DOTALL,
    )
    bottom = re.search(
        r'<nav\s+id="bottom-nav".*?</nav>',
        html,
        flags=re.DOTALL,
    )
    assert sidebar is not None
    assert bottom is not None
    assert 'aria-label="主导航"' in sidebar.group(0)
    assert 'aria-label="移动端主导航"' in bottom.group(0)
    assert " hidden" in bottom.group(0).split(">", 1)[0]

    expected_targets = [
        "project-section",
        "session-section",
        "task-section",
        "approval-section",
        "history-section",
    ]
    for nav in (sidebar.group(0), bottom.group(0)):
        assert re.findall(r'data-section-target="([^"]+)"', nav) == expected_targets
        buttons = re.findall(r"<button\b[^>]*>", nav)
        assert len(buttons) == 5
        assert all('type="button"' in button for button in buttons)

    for heading_id, expected_text in (
        ("project-title", "项目"),
        ("session-title", "会话"),
        ("task-title", "任务"),
        ("approval-title", "审批"),
        ("history-title", "历史"),
    ):
        assert (
            f'<h3 id="{heading_id}">{expected_text}</h3>'
            in html
        )

    for forbidden_role in ('role="menu"', 'role="menubar"', 'role="tablist"'):
        assert forbidden_role not in html


def test_responsive_sidebar_layout_and_scroll_offsets_use_layout_tokens():
    css = (Path(FRONTEND_DIR) / "styles.css").read_text(encoding="utf-8")
    rules = _css_rules(css)

    def declarations(selector: str) -> list[str]:
        normalized = _normalize_space(selector)
        return [
            body
            for candidate, body in rules
            if candidate == normalized
        ]

    light = _parse_css_variables(css, ":root")
    assert light["layout-sidebar-width"] == "14rem"
    assert light["layout-content-width"] == "70rem"
    assert light["layout-header-min-height"] == "4.25rem"
    assert light["layout-scroll-offset"] == "8rem"
    assert float(light["layout-scroll-offset"].removesuffix("rem")) > float(
        light["layout-header-min-height"].removesuffix("rem")
    )

    sidebar_base = declarations(".sidebar-nav")
    assert any("display: none;" in body for body in sidebar_base)

    main_blocks = declarations(".app-content")
    assert any("min-width: 0;" in body for body in main_blocks)
    assert any(
        "width: min(100%, var(--layout-content-width));" in body
        for body in main_blocks
    )

    authenticated_shell = declarations(
        'body[data-auth-state="authenticated"] .app-shell'
    )
    assert any("display: grid;" in body for body in authenticated_shell)
    assert any(
        "grid-template-columns: var(--layout-sidebar-width) minmax(0, 1fr);"
        in body
        for body in authenticated_shell
    )
    assert any("padding-bottom: 0;" in body for body in authenticated_shell)

    authenticated_sidebar = declarations(
        'body[data-auth-state="authenticated"] .sidebar-nav'
    )
    assert any("display: flex;" in body for body in authenticated_sidebar)
    assert any("position: fixed;" in body for body in authenticated_sidebar)
    assert any(
        "top: var(--layout-header-min-height);" in body
        for body in authenticated_sidebar
    )
    assert any("bottom: 0;" in body for body in authenticated_sidebar)
    assert any("left: 0;" in body for body in authenticated_sidebar)
    assert any(
        "width: var(--layout-sidebar-width);" in body
        for body in authenticated_sidebar
    )
    assert any("overflow-y: auto;" in body for body in authenticated_sidebar)
    assert any("z-index: 5;" in body for body in authenticated_sidebar)

    authenticated_bottom = declarations(
        'body[data-auth-state="authenticated"] .bottom-nav'
    )
    assert any("display: none;" in body for body in authenticated_bottom)

    active_sidebar = declarations(
        '.sidebar-nav button[aria-current="location"]'
    )
    assert any(
        "background: var(--color-info-surface);" in body
        for body in active_sidebar
    )
    assert any(
        "box-shadow: inset 3px 0 0 var(--color-primary);" in body
        for body in active_sidebar
    )
    assert all("#" not in body for body in active_sidebar)

    for selector in (".feature-card", ".detail-panel", ".history-list"):
        assert any(
            "scroll-margin-top: var(--layout-scroll-offset);" in body
            for body in declarations(selector)
        )

    normalized_css = _normalize_space(css)
    assert "overflow-x: clip;" in css
    assert "overflow-x: hidden;" not in css
    assert (
        "@media (min-width: 560px) { :root { "
        "--layout-scroll-offset: 5.5rem; }"
    ) in normalized_css
    assert "scroll-padding-top" not in css
    assert "@media (max-width: 559px)" in css
    assert "flex-basis: 100%;" in css
    assert "@media (min-width: 1024px)" in css


def test_task_output_cards_use_safe_text_and_mobile_wrapping_rules():
    app = (Path(FRONTEND_DIR) / "app.js").read_text(encoding="utf-8")
    css = (Path(FRONTEND_DIR) / "styles.css").read_text(encoding="utf-8")
    normalized_css = _normalize_space(css)

    assert ".innerHTML" not in app
    assert "textContent" in app
    assert "navigator.clipboard" in app
    assert "writeText" in app

    assert ".detail-content-card" in css
    assert ".captured-output-content" in css
    assert "overflow-wrap: anywhere;" in css
    assert "white-space: pre-wrap;" in css
    assert "user-select: text;" in css
    assert '.detail-content-text[data-collapsed="true"]' in css
    assert "max-height: 29.7em;" in css
    assert ".validation-rule-list" in css
    assert ".technical-disclosure" in css

    mobile_start = css.index("@media (max-width: 559px)")
    mobile_end = css.index("@media (min-width: 560px)", mobile_start)
    mobile_css = _normalize_space(css[mobile_start:mobile_end])
    assert ".content-actions { justify-content: stretch; }" in mobile_css
    assert "width: 100%;" in mobile_css
    assert "flex-basis: 100%;" in mobile_css
    assert "min-width: 0;" in normalized_css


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
