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
