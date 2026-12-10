# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for app.models module."""

import importlib
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import httpx2
import pytest
from lightkube import ApiError
from lightkube.resources.core_v1 import Pod, Service, ServiceAccount

from app.constants import (
    MANAGED_BY_LABEL,
    MANAGED_BY_SPARK8T,
    SPARK_APP_SELECTOR_LABEL,
    UI_INTEGRATION_HUB_LABEL,
)
from app.models import HTTPRoute, UIConfig
from app.route_controller.main import RouteController


def test_missing_ui_config_is_reported(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    config_path = tmp_path / "spark-ui.json"
    with pytest.raises(FileNotFoundError):
        UIConfig.from_file(config_path)
    assert f"Spark UI configuration file not found: {config_path}" in caplog.text


@pytest.mark.parametrize("module_name", ["app.route_controller.main", "app.ui_server.main"])
def test_service_reports_missing_ui_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    module_name: str,
) -> None:
    module = importlib.import_module(module_name)
    config_path = tmp_path / "spark-ui.json"
    monkeypatch.setattr(
        module,
        "parse_args",
        lambda: SimpleNamespace(config=str(config_path), allowlist="allowlist"),
    )
    with pytest.raises(FileNotFoundError):
        module.main()
    assert f"Spark UI configuration file not found: {config_path}" in caplog.text


def test_ui_config_from_file(tmp_path: Path) -> None:
    config_path = tmp_path / "spark-ui.json"
    config_path.write_text('{"owner":"hub","external_url":null,"gateway":null}')
    assert UIConfig.from_file(config_path) == UIConfig("hub", None, None)


def not_found() -> ApiError:
    request = httpx2.Request("GET", "https://kubernetes")
    status = {"kind": "Status", "apiVersion": "v1", "metadata": {}, "code": 404}
    return ApiError(response=httpx2.Response(404, json=status, request=request))


@pytest.fixture
def driver(tmp_path: Path):
    allowlist = tmp_path / "allowlist"
    allowlist.write_text("work:*\n")
    controller = RouteController(
        UIConfig(
            owner="hub",
            external_url="https://example.com/spark-ui",
            gateway={"namespace": "gateway", "gateway_name": "gw"},
        ),
        allowlist,
    )
    pod = Pod.from_dict(
        {
            "metadata": {
                "name": "driver-pod",
                "namespace": "work",
                "uid": "pod-uid",
                "labels": {"spark-role": "driver", SPARK_APP_SELECTOR_LABEL: "app-id"},
            },
            "spec": {"containers": [], "serviceAccountName": "driver"},
            "status": {"phase": "Running"},
        }
    )
    service = Service.from_dict(
        {
            "metadata": {
                "name": "driver-svc",
                "namespace": "work",
                "uid": "service-uid",
                "labels": {SPARK_APP_SELECTOR_LABEL: "app-id"},
                "ownerReferences": [
                    {"apiVersion": "v1", "kind": "Pod", "name": "driver-pod", "uid": "pod-uid"}
                ],
            },
            "spec": {
                "selector": {"spark-role": "driver", SPARK_APP_SELECTOR_LABEL: "app-id"},
                "ports": [{"name": "spark-ui", "port": 4040}],
            },
        }
    )
    account = ServiceAccount.from_dict(
        {
            "metadata": {
                "name": "driver",
                "namespace": "work",
                "labels": {MANAGED_BY_LABEL: MANAGED_BY_SPARK8T},
            }
        }
    )
    route = SimpleNamespace(metadata=SimpleNamespace(name="old-route", namespace="work"))
    resources = {Service: [service], HTTPRoute: [route]}
    client = Mock()
    client.get.return_value = account
    client.list.side_effect = lambda resource, **_kwargs: resources[resource]
    controller.client = client
    return controller, pod, service, account, resources


def test_running_eligible_driver_gets_route(driver) -> None:
    controller, pod, service, _account, _resources = driver

    controller.reconcile(pod)

    route = controller.client.apply.call_args.args[0]
    assert route.metadata.ownerReferences[0].uid == service.metadata.uid
    assert route.spec["rules"][0]["backendRefs"] == [{"name": "driver-svc", "port": 4040}]
    controller.client.delete.assert_not_called()


@pytest.mark.parametrize(
    "case",
    [
        "Pending",
        "Succeeded",
        "Failed",
        "Unknown",
        "deleting",
        "allowlist",
        "unmanaged",
        "no-account",
    ],
)
def test_inactive_or_ineligible_driver_route_is_deleted(driver, case: str) -> None:
    controller, pod, _service, account, _resources = driver
    if case == "deleting":
        pod.metadata.deletionTimestamp = datetime.now(timezone.utc)
    elif case == "allowlist":
        controller.allowlist.write_text("other:*\n")
    elif case == "unmanaged":
        account.metadata.labels = {}
    elif case == "no-account":
        controller.client.get.side_effect = not_found()
    else:
        pod.status.phase = case

    controller.reconcile(pod)

    controller.client.apply.assert_not_called()
    controller.client.list.assert_called_once_with(
        HTTPRoute,
        namespace="work",
        labels={UI_INTEGRATION_HUB_LABEL: "hub", SPARK_APP_SELECTOR_LABEL: "app-id"},
    )
    controller.client.delete.assert_called_once_with(HTTPRoute, "old-route", namespace="work")


def test_route_already_deleted_is_ignored(driver) -> None:
    controller, pod, _service, _account, _resources = driver
    pod.status.phase = "Succeeded"
    controller.client.delete.side_effect = not_found()

    controller.reconcile(pod)


@pytest.mark.parametrize("mismatch", ["missing", "owner", "selector", "port"])
def test_driver_without_matching_service_is_logged(
    driver, caplog: pytest.LogCaptureFixture, mismatch: str
) -> None:
    controller, pod, service, _account, resources = driver
    if mismatch == "missing":
        resources[Service] = []
    elif mismatch == "owner":
        service.metadata.ownerReferences[0].uid = "other-uid"
    elif mismatch == "selector":
        service.spec.selector = {"spark-role": "executor"}
    else:
        service.spec.ports[0].name = "driver-rpc-port"

    controller.reconcile(pod)

    controller.client.apply.assert_not_called()
    controller.client.delete.assert_not_called()
    assert "No driver Service found for work/driver-pod (app-id)" in caplog.text


def run_main(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config: str) -> Mock:
    module = importlib.import_module("app.route_controller.main")
    config_path = tmp_path / "spark-ui.json"
    config_path.write_text(config)
    monkeypatch.setattr(
        module,
        "parse_args",
        lambda: SimpleNamespace(config=str(config_path), allowlist="allowlist", timeout=45),
    )
    controller = Mock()
    monkeypatch.setattr(module, "RouteController", lambda *_args: controller)
    return module, controller


def test_controller_reconciles_each_driver_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module, controller = run_main(
        tmp_path,
        monkeypatch,
        '{"owner":"hub","external_url":"https://example.com","gateway":{"gateway_name":"gw"}}',
    )
    added, modified, deleted = Mock(), Mock(), Mock()
    controller.client.watch.return_value = iter(
        [("ADDED", added), ("MODIFIED", modified), ("DELETED", deleted)]
    )

    with pytest.raises(RuntimeError, match="Pod watch ended unexpectedly"):
        module.main()

    controller.client.watch.assert_called_once_with(
        Pod, namespace="*", labels={"spark-role": "driver"}, server_timeout=45
    )
    assert controller.reconcile.call_args_list == [call(added), call(modified)]


def test_disabled_routing_removes_routes_and_exits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module, controller = run_main(
        tmp_path, monkeypatch, '{"owner":"hub","external_url":null,"gateway":null}'
    )

    module.main()

    controller.delete_hub_routes.assert_called_once_with()
    controller.client.watch.assert_not_called()


class TestUIConfig:
    """Tests for UIConfig dataclass."""

    def test_uiconfig_creation_all_fields(self) -> None:
        """Test UIConfig can be instantiated with all fields."""
        # When
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/spark-hub",
            gateway={"name": "gateway", "namespace": "default"},
            authorized_users="user1,user2",
        )

        # Then
        assert config.owner == "test-charm"
        assert config.external_url == "https://example.com/spark-hub"
        assert config.gateway == {"name": "gateway", "namespace": "default"}
        assert config.authorized_users == "user1,user2"

    def test_uiconfig_creation_required_fields_only(self) -> None:
        """Test UIConfig can be created with only required fields."""
        # When
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/spark-hub",
            gateway=None,
        )

        # Then
        assert config.owner == "test-charm"
        assert config.external_url == "https://example.com/spark-hub"
        assert config.gateway is None
        assert config.authorized_users is None

    def test_uiconfig_is_frozen(self) -> None:
        """Test that UIConfig is immutable (frozen)."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/spark-hub",
            gateway=None,
        )

        # When/Then
        with pytest.raises(AttributeError):
            config.owner = "other-charm"

    def test_uiconfig_prefix_with_path(self) -> None:
        """Test prefix property extracts path from external URL."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/spark-hub/path",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == "/spark-hub/path"

    def test_uiconfig_prefix_with_root_path(self) -> None:
        """Test prefix property with root path only."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == ""

    def test_uiconfig_prefix_with_no_path(self) -> None:
        """Test prefix property when URL has no path."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == ""

    def test_uiconfig_prefix_strips_trailing_slash(self) -> None:
        """Test prefix property strips trailing slashes."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com/spark-hub/",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == "/spark-hub"

    def test_uiconfig_prefix_with_empty_external_url(self) -> None:
        """Test prefix property when external_url is empty string."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == ""

    def test_uiconfig_prefix_with_none_external_url(self) -> None:
        """Test prefix property when external_url is None."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url=None,
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == ""

    def test_uiconfig_prefix_with_complex_path(self) -> None:
        """Test prefix property with complex path and query string."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com:8080/apps/spark-hub?param=value",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        # Query string should not be included in path
        assert prefix == "/apps/spark-hub"

    def test_uiconfig_prefix_with_port(self) -> None:
        """Test prefix property correctly handles URLs with port."""
        # Given
        config = UIConfig(
            owner="test-charm",
            external_url="https://example.com:8080/spark-hub",
            gateway=None,
        )

        # When
        prefix = config.prefix

        # Then
        assert prefix == "/spark-hub"
