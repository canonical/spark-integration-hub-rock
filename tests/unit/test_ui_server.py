# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the Spark UI index server."""

from unittest.mock import Mock

import httpx2
import pytest
from lightkube.generic_resource import GenericNamespacedResource
from webtest import TestApp

from app.constants import SPARK_APP_NAME_ANNOTATION, SPARK_APP_SELECTOR_LABEL
from app.models import HTTPRoute, UIConfig
from app.ui_server import main as ui_server

CONFIG = UIConfig(
    owner="hub",
    external_url="https://example.com/spark-ui/",
    gateway={"namespace": "gateway", "gateway_name": "gw"},
)


def route(namespace: str, app_id: str, app_name: str) -> GenericNamespacedResource:
    return HTTPRoute.from_dict(
        {
            "metadata": {
                "name": f"{app_id}-hub",
                "namespace": namespace,
                "labels": {SPARK_APP_SELECTOR_LABEL: app_id},
                "annotations": {SPARK_APP_NAME_ANNOTATION: app_name},
            },
        }
    )


@pytest.fixture
def k8s(monkeypatch: pytest.MonkeyPatch) -> Mock:
    client = Mock()
    client.list.return_value = [route("work", "spark-123", '<pi> "x"')]
    monkeypatch.setattr(ui_server, "Client", lambda: client)
    return client


@pytest.mark.parametrize("path", ["/", "/spark-ui", "/spark-ui/"])
def test_index_lists_routes(k8s: Mock, path: str) -> None:
    res = TestApp(ui_server.create_app(CONFIG)).get(path)

    assert res.content_type == "text/html"
    assert res.headers["Cache-Control"] == "no-store"
    assert res.headers["X-Content-Type-Options"] == "nosniff"
    assert 'href="https://example.com/spark-ui/work/spark-123/"' in res.text
    assert 'href="/spark-ui/static/index.css"' in res.text
    assert "1 active application routes" in res.text
    assert '<th scope="row">&lt;pi&gt; &quot;x&quot;</th>' in res.text
    assert 'aria-label="Open UI for &lt;pi&gt; &quot;x&quot; (opens in a new tab)"' in res.text
    assert "ui-empty" not in res.text


def test_index_without_routes_shows_empty_state(k8s: Mock) -> None:
    k8s.list.return_value = []

    res = TestApp(ui_server.create_app(CONFIG)).get("/")

    assert "No running applications" in res.text
    assert "<table" not in res.text


def test_index_fails_explicitly_on_api_error(k8s: Mock) -> None:
    k8s.list.side_effect = httpx2.ConnectError("boom")

    res = TestApp(ui_server.create_app(CONFIG)).get("/", status=503)

    assert "Unable to retrieve application routes" in res.text


def test_unconfigured_ui_does_not_query_kubernetes(k8s: Mock) -> None:
    config = UIConfig(owner="hub", external_url=None, gateway=None)

    res = TestApp(ui_server.create_app(config)).get("/")

    assert "UI exposure is not configured" in res.text
    assert "<table" not in res.text
    k8s.list.assert_not_called()


@pytest.mark.parametrize("prefix", ["/static", "/spark-ui/static"])
def test_packaged_asset_is_served(prefix: str) -> None:
    res = TestApp(ui_server.create_app(CONFIG)).get(f"{prefix}/index.css")

    assert res.content_type == "text/css"
    assert res.headers["X-Content-Type-Options"] == "nosniff"


@pytest.mark.parametrize(
    "path", ["/static/README.txt", "/static/..%2Fmain.py", "/static/../main.py"]
)
def test_unpackaged_files_are_not_served(path: str) -> None:
    TestApp(ui_server.create_app(CONFIG)).get(path, status=404)


def test_unknown_path_is_not_found() -> None:
    res = TestApp(ui_server.create_app(CONFIG)).get("/spark-ui/work/gone/", status=404)

    assert "Application route unavailable; it may have finished." in res.text


@pytest.mark.parametrize(
    ("headers", "status"),
    [
        ({}, 403),
        ({"X-Auth-Request-Email": "mallory@example.com"}, 403),
        ({"X-Auth-Request-Email": "alice@example.com"}, 200),
    ],
)
def test_authorized_users_are_enforced(k8s: Mock, headers: dict[str, str], status: int) -> None:
    config = UIConfig(
        owner="hub",
        external_url=CONFIG.external_url,
        gateway=CONFIG.gateway,
        authorized_users="alice@example.com,bob@example.com",
    )
    app = TestApp(ui_server.create_app(config))

    app.get("/", headers=headers, status=status)
    app.get("/static/index.css", headers=headers, status=status)
