#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Helper utilities for integration hub app."""

import fnmatch
import logging
import re
import sys
from pathlib import Path
from typing import NamedTuple


logger = logging.getLogger(__name__)
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] (%(threadName)s) (%(funcName)s) %(message)s",
)


class ServiceAccountNames(NamedTuple):
    """Service Account denomination."""

    namespace: str
    name: str


class ServiceAccountPatterns(NamedTuple):
    """Service account shell-style patterns for the namespace and the actual resource name."""

    namespace: str
    name: str


def build_patterns(allowlist: list[str]) -> list[ServiceAccountPatterns]:
    """Build shell-style patterns from allowlist."""
    patterns = []
    for entry in allowlist:
        ns, _, sa = entry.partition(":")
        patterns.append(ServiceAccountPatterns(fnmatch.translate(ns), fnmatch.translate(sa)))

    return patterns


def is_allowed(
    service_account: ServiceAccountNames, patterns: list[ServiceAccountPatterns]
) -> bool:
    """Compare a service account against a list of shell-style patterns."""
    return any(
        re.match(sa_patterns.namespace, service_account.namespace)
        and re.match(sa_patterns.name, service_account.name)
        for sa_patterns in patterns
    )


def get_allowlist(file_path: Path) -> list[str]:
    """Get the service accounts allowlist from a file.

    Args:
        file_path (Path): The path to the allowlist file.

    Returns:
        list[str]: The list of allowed service accounts.
    """
    allowlist: list[str] = []
    try:
        with file_path.open("r") as f:
            allowlist = [entry.strip() for entry in f.read().splitlines()]
    except (FileNotFoundError, IsADirectoryError):
        # IsADirectoryError happens when the env var is not defined:
        # Path("") is Path(".")
        logger.warning("Did not find allowlist, proceeding without it...")
        allowlist = []
    return allowlist
