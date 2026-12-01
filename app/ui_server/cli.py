#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""The command-line interface (CLI) module for the Integration Hub UI server process."""

import argparse

from app.constants import TIMEOUT_DEFAULT_SECONDS


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments for the Integration Hub UI server process."""
    parser = argparse.ArgumentParser(
        description=(
            "The command-line interface for the Integration Hub UI server process, "
            "that serves an index page where users can view the routes to various Spark applications."
        )
    )
    parser.add_argument(
        "-a",
        "--app-name",
        help="The name of the application",
        required=True,
        type=str,
        default="",
    )
    parser.add_argument(
        "-c",
        "--config",
        help="The configuration path.",
        type=str,
    )
    parser.add_argument(
        "-t",
        "--timeout",
        help="The timeout in seconds for the client to close the request to watch the K8s resource.",
        default=TIMEOUT_DEFAULT_SECONDS,
        type=int,
    )
    return parser.parse_args()
