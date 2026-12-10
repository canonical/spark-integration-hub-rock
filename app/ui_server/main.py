# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Spark Applications UI index page server."""

import logging
from dataclasses import dataclass
from pathlib import Path

from bottle import (
    Bottle,
    HTTPResponse,
    SimpleTemplate,
    abort,
    request,
    response,
    static_file,
)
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
INDEX_TEMPLATE = SimpleTemplate(
    source=(Path(__file__).parent / "index.html").read_text(encoding="utf-8")
)
STATIC_DIR = Path(__file__).parent / "static"
STATIC_FILES = {path.name for path in STATIC_DIR.iterdir() if path.suffix in (".css", ".woff2")}


@dataclass(frozen=True)
class AppLink:
    """A running Spark application's entry on the index page."""

    namespace: str
    name: str
    id: str
    url: str


def render_index(config: UIConfig, routes: list[GenericNamespacedResource]) -> str:
    """Render this hub's routes without claiming driver HTTP readiness."""
    external_url = (config.external_url or "").rstrip("/")
    apps = []
    for route in routes:
        assert route.metadata and route.metadata.namespace and route.metadata.labels
        app_id = route.metadata.labels.get(SPARK_APP_SELECTOR_LABEL)
        if not app_id or route.metadata.deletionTimestamp:
            continue
        namespace = route.metadata.namespace
        apps.append(
            AppLink(
                namespace=namespace,
                name=(route.metadata.annotations or {}).get(SPARK_APP_NAME_ANNOTATION)
                or "Unknown",
                id=app_id,
                url=f"{external_url}/{namespace}/{app_id}/",
            )
        )
    apps.sort(key=lambda app: (app.namespace, app.id))

    if not config.external_url or not config.gateway:
        message = "UI exposure is not configured"
        detail = "Connect ingress and gateway-metadata to enable application UI access."
    else:
        message = "" if apps else "No running applications"
        detail = (
            "Submit a Spark application using a monitored service account, then refresh this page."
        )
    # SimpleTemplate HTML-escapes every {{ }} expression, including quotes.
    return INDEX_TEMPLATE.render(
        asset_base=f"{config.prefix}/static",
        refresh_url=f"{config.prefix}/",
        apps=apps,
        message=message,
        detail=detail,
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
