# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Module containing custom resource definitions and model classes."""

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Type
from urllib.parse import urlsplit

from lightkube.generic_resource import GenericNamespacedResource, create_namespaced_resource

logger = logging.getLogger(__name__)

AuthorizationPolicy: Type[GenericNamespacedResource] = create_namespaced_resource(
    "security.istio.io",
    "v1",
    "AuthorizationPolicy",
    "authorizationpolicies",
)

HTTPRoute: Type[GenericNamespacedResource] = create_namespaced_resource(
    "gateway.networking.k8s.io", "v1", "HTTPRoute", "httproutes"
)


@dataclass(frozen=True)
class UIConfig:
    """Route configuration supplied by the charm's ingress relations."""

    owner: str
    external_url: str | None
    gateway: dict[str, str] | None
    authorized_users: str | None = None

    @classmethod
    def from_file(cls, path: Path) -> "UIConfig":
        """Read the UI configuration from a JSON file."""
        try:
            contents = path.read_text()
        except FileNotFoundError:
            logger.error("Spark UI configuration file not found: %s", path)
            raise
        return cls(**json.loads(contents))

    @property
    def prefix(self) -> str:
        """Return the path allocated by the ordinary ingress relation."""
        return urlsplit(self.external_url or "").path.rstrip("/")
