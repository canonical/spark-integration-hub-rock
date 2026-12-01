# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Helper utilities for HTTP routes controller."""

import hashlib
import logging
from ipaddress import ip_address
from typing import Any
from urllib.parse import urlsplit

from lightkube.generic_resource import GenericNamespacedResource
from lightkube.resources.core_v1 import Pod, Service

from app.constants import (
    MANAGED_BY_INTEGRATION_HUB,
    MANAGED_BY_LABEL,
    UI_INTEGRATION_HUB_LABEL,
    SPARK_APP_SELECTOR_LABEL,
    SPARK_APP_NAME_LABEL,
    SPARK_APP_NAME_ANNOTATION,
)

from app.models import HTTPRoute, UIConfig

logger = logging.getLogger(__name__)


def get_http_route(
    config: UIConfig, pod: Pod, service: Service, port: int
) -> GenericNamespacedResource:
    """Build an application route owned by its Spark-created driver Service."""
    assert pod.metadata and pod.metadata.labels and service.metadata and config.gateway
    assert service.metadata.uid and service.metadata.namespace and service.metadata.name
    app_id = pod.metadata.labels[SPARK_APP_SELECTOR_LABEL]
    app_name = pod.metadata.labels.get(SPARK_APP_NAME_LABEL)
    prefix = f"{config.prefix}/{service.metadata.namespace}/{app_id}"
    suffix = hashlib.sha256(service.metadata.uid.encode()).hexdigest()[:16]
    parsed = urlsplit(config.external_url or "")
    manifest: dict[str, Any] = {
        "apiVersion": "gateway.networking.k8s.io/v1",
        "kind": "HTTPRoute",
        "metadata": {
            "name": f"{app_id}-{config.owner}-{suffix}",
            "namespace": service.metadata.namespace,
            "labels": {
                MANAGED_BY_LABEL: MANAGED_BY_INTEGRATION_HUB,
                UI_INTEGRATION_HUB_LABEL: config.owner,
                SPARK_APP_SELECTOR_LABEL: app_id,
            },
            "annotations": ({SPARK_APP_NAME_ANNOTATION: app_name} if app_name else {}),
            # important -- set Service as the owner, such that this gets auto cleaned up when service goes down
            "ownerReferences": [
                {
                    "apiVersion": "v1",
                    "kind": "Service",
                    "name": service.metadata.name,
                    "uid": service.metadata.uid,
                }
            ],
        },
        "spec": {
            "parentRefs": [
                {
                    "group": "gateway.networking.k8s.io",
                    "kind": "Gateway",
                    "name": config.gateway["gateway_name"],
                    "namespace": config.gateway["namespace"],
                    "sectionName": "https-443" if parsed.scheme == "https" else "http-80",
                }
            ],
            "rules": [
                {
                    "matches": [{"path": {"type": "PathPrefix", "value": prefix}}],
                    "filters": [
                        {
                            "type": "URLRewrite",
                            "urlRewrite": {
                                "path": {
                                    "type": "ReplacePrefixMatch",
                                    "replacePrefixMatch": "/",
                                }
                            },
                        },
                        {
                            "type": "RequestHeaderModifier",
                            "requestHeaderModifier": {
                                "set": [{"name": "X-Forwarded-Context", "value": prefix}]
                            },
                        },
                    ],
                    "backendRefs": [{"name": service.metadata.name, "port": port}],
                }
            ],
        },
    }
    # Gateway API forbids IP literals in hostnames, including development LB addresses.
    assert parsed.hostname
    try:
        ip_address(parsed.hostname)
    except ValueError:
        manifest["spec"]["hostnames"] = [parsed.hostname]
    return HTTPRoute.from_dict(manifest)
