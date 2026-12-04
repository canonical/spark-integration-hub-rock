# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Integration tests for Spark UI routes."""

import json
from ipaddress import ip_address
from urllib.parse import urlsplit

from lightkube import Client
from lightkube.resources.core_v1 import ConfigMap, Pod, Service
from utils import wait_until

from app.constants import (
    MANAGED_BY_INTEGRATION_HUB,
    MANAGED_BY_LABEL,
    SPARK_APP_NAME_ANNOTATION,
    SPARK_APP_NAME_LABEL,
    SPARK_APP_SELECTOR_LABEL,
    UI_INTEGRATION_HUB_LABEL,
)
from app.models import HTTPRoute


def test_route_controller_creates_httproute_for_driver_pod(
    client: Client, namespace: str, spark_driver_pod: Pod
) -> None:
    """Verify a running Spark driver has a route to its UI service."""
    pod = spark_driver_pod
    app_id = pod.metadata.labels[SPARK_APP_SELECTOR_LABEL]
    config_map = client.get(ConfigMap, "hub-spark-ui-config", namespace=namespace)
    config = json.loads(config_map.data["spark-ui.json"])
    owner = config["owner"]

    def find_routes():
        return list(
            client.list(
                HTTPRoute,
                namespace=namespace,
                labels={SPARK_APP_SELECTOR_LABEL: app_id, UI_INTEGRATION_HUB_LABEL: owner},
            )
        )

    routes = wait_until(find_routes, timeout=120, description=f"HTTPRoute for {app_id}")
    assert len(routes) == 1
    assert client.get(Pod, pod.metadata.name, namespace=namespace).status.phase == "Running"

    services = [
        service
        for service in client.list(
            Service, namespace=namespace, labels={SPARK_APP_SELECTOR_LABEL: app_id}
        )
        if any(
            ref.kind == "Pod" and ref.uid == pod.metadata.uid
            for ref in service.metadata.ownerReferences or []
        )
    ]
    assert len(services) == 1
    service = services[0]
    ui_ports = [port.port for port in service.spec.ports if port.name == "spark-ui"]
    assert len(ui_ports) == 1

    route = routes[0].to_dict()
    metadata = route["metadata"]
    spec = route["spec"]
    assert metadata["namespace"] == namespace
    assert metadata["labels"][MANAGED_BY_LABEL] == MANAGED_BY_INTEGRATION_HUB
    assert metadata["labels"][UI_INTEGRATION_HUB_LABEL] == owner
    assert metadata["labels"][SPARK_APP_SELECTOR_LABEL] == app_id
    if app_name := pod.metadata.labels.get(SPARK_APP_NAME_LABEL):
        assert metadata["annotations"][SPARK_APP_NAME_ANNOTATION] == app_name
    assert any(
        ref["kind"] == "Service" and ref["uid"] == service.metadata.uid
        for ref in metadata["ownerReferences"]
    )

    url = urlsplit(config["external_url"])
    assert spec["parentRefs"] == [
        {
            "group": "gateway.networking.k8s.io",
            "kind": "Gateway",
            "name": config["gateway"]["gateway_name"],
            "namespace": config["gateway"]["namespace"],
            "sectionName": "https-443" if url.scheme == "https" else "http-80",
        }
    ]
    try:
        assert url.hostname
        ip_address(url.hostname)
    except ValueError:
        assert spec["hostnames"] == [url.hostname]
    else:
        assert not spec.get("hostnames")
    prefix = f"{url.path.rstrip('/')}/{namespace}/{app_id}"
    rule = spec["rules"][0]
    assert rule["matches"] == [{"path": {"type": "PathPrefix", "value": prefix}}]
    assert len(rule["backendRefs"]) == 1
    backend = rule["backendRefs"][0]
    assert backend["name"] == service.metadata.name
    assert backend["port"] == ui_ports[0]
    assert rule["filters"] == [
        {
            "type": "URLRewrite",
            "urlRewrite": {"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/"}},
        },
        {
            "type": "RequestHeaderModifier",
            "requestHeaderModifier": {"set": [{"name": "X-Forwarded-Context", "value": prefix}]},
        },
    ]
