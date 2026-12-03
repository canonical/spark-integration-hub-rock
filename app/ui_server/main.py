# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Spark Applications UI index page server."""

import logging
from html import escape
from pathlib import Path
from string import Template
from typing import cast

from bottle import Bottle, HTTPResponse, abort, request, response, static_file
from httpx2 import HTTPError
from lightkube import ApiError, Client
from lightkube.core.exceptions import ConfigError
from lightkube.generic_resource import GenericNamespacedResource
from waitress import serve

from app.constants import (
    SPARK_APP_NAME_ANNOTATION,
    SPARK_APP_SELECTOR_LABEL,
    SPARK_UI_SERVER_BIND_HOST,
    SPARK_UI_SERVER_BIND_PORT,
    UI_INTEGRATION_HUB_LABEL,
)
from app.models import HTTPRoute, UIConfig
from app.ui_server.cli import parse_args

logger = logging.getLogger(__name__)
INDEX_TEMPLATE = Template((Path(__file__).parent / "index.html").read_text(encoding="utf-8"))
STATIC_DIR = Path(__file__).parent / "static"
STATIC_FILES = {path.name for path in STATIC_DIR.iterdir() if path.suffix in (".css", ".woff2")}


def render_index(config: UIConfig, routes: list[GenericNamespacedResource]) -> str:
    """Render this hub's routes without claiming driver HTTP readiness."""
    rows = []
    for route in sorted(
        routes,
        key=lambda item: (
            (item.metadata.namespace or "") if item.metadata else "",
            (item.metadata.name or "") if item.metadata else "",
        ),
    ):
        assert route.metadata and route.metadata.namespace and route.metadata.labels
        app_id = route.metadata.labels.get(SPARK_APP_SELECTOR_LABEL)
        if not app_id or route.metadata.deletionTimestamp:
            continue
        namespace = route.metadata.namespace
        app_name = (route.metadata.annotations or {}).get(SPARK_APP_NAME_ANNOTATION) or "Unknown"
        external_url = cast(str, config.external_url).rstrip("/")
        url = f"{external_url}/{namespace}/{app_id}/"
        rows.append(
            f'<tr><td>{escape(namespace)}</td><th scope="row">{escape(app_name)}</th>'
            f"<td><code>{escape(app_id)}</code></td>"
            f'<td class="ui-actions"><a class="p-button" href="{escape(url, quote=True)}" '
            'target="_blank" rel="noopener noreferrer" '
            f'aria-label="Open UI for {escape(app_name, quote=True)} (opens in a new tab)">'
            'Open UI <i class="p-icon--external-link">Opens in a new tab</i></a></td></tr>'
        )
    message = "No running applications" if not rows else ""
    detail = (
        "Submit a Spark application using a monitored service account, then refresh this page."
    )
    if not config.external_url or not config.gateway:
        message = "UI exposure is not configured"
        detail = "Connect ingress and gateway-metadata to enable application UI access."
    return INDEX_TEMPLATE.substitute(
        asset_base=escape(f"{config.prefix}/static", quote=True),
        refresh_url=escape(f"{config.prefix}/", quote=True),
        route_count=len(rows),
        route_rows="".join(rows),
        empty_state_hidden="" if message else "hidden",
        table_hidden="" if rows else "hidden",
        message=escape(message),
        detail=escape(detail),
    )


def _authorize(config: UIConfig) -> None:
    """Reject requests from identities not allowed to view Spark UIs."""
    if config.authorized_users is None:
        return
    identity = request.get_header("X-Auth-Request-Email")
    allowed = config.authorized_users.split(",")
    if not identity or ("*" not in allowed and identity not in allowed):
        logger.warning("Denied Spark UI index request: identity missing or unauthorized")
        abort(403, "User is not authorized to view Spark UIs")


def create_app(config: UIConfig) -> Bottle:
    """Build the WSGI app serving the index page and its bundled assets."""
    app = Bottle()
    app.add_hook("before_request", lambda: _authorize(config))

    @app.hook("after_request")
    def finalize() -> None:
        """Set security headers and send request logs to Pebble."""
        response.set_header("Cache-Control", "no-store")
        response.set_header("X-Content-Type-Options", "nosniff")
        logger.info("%s %s %s", request.method, request.path, response.status)

    @app.get(["/static/<name>", f"{config.prefix}/static/<name>"])
    def asset(name: str) -> HTTPResponse:
        """Serve only packaged assets; never resolve a request as an arbitrary file path."""
        if name not in STATIC_FILES:
            abort(404, "Asset not found")
        return static_file(name, root=str(STATIC_DIR))

    @app.get(sorted({"/", config.prefix or "/", f"{config.prefix}/"}))
    def index() -> str:
        """Fetch the hub's route list on demand, failing explicitly on API errors."""
        routes = []
        if config.external_url and config.gateway:
            try:
                routes = list(
                    Client().list(
                        HTTPRoute,
                        namespace="*",
                        labels={UI_INTEGRATION_HUB_LABEL: config.owner},
                    )
                )
            except (HTTPError, ConfigError, ApiError):
                logger.exception("Failed to list Spark UI routes")
                abort(503, "Unable to retrieve application routes")
        response.content_type = "text/html; charset=utf-8"
        return render_index(config, routes)

    @app.get("/<path:path>")
    def not_found(path: str) -> None:
        """Explain why a Spark application link may no longer resolve."""
        abort(404, "Application route unavailable; it may have finished.")

    return app


def main() -> None:
    """Serve the index page with a production WSGI server; routing runs in another service."""
    logging.basicConfig(level=logging.INFO)
    args = parse_args()
    config = UIConfig.from_file(Path(args.config))
    serve(
        create_app(config),
        host=SPARK_UI_SERVER_BIND_HOST,
        port=SPARK_UI_SERVER_BIND_PORT,
        channel_timeout=30,
        # The app only serves GET requests, so refuse any meaningful request body.
        max_request_body_size=1024,
        ident="",
    )


if __name__ == "__main__":
    main()
