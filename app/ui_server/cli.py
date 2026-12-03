#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""The command-line interface (CLI) module for the Integration Hub UI server process."""

import argparse


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments for the Integration Hub UI server process."""
    parser = argparse.ArgumentParser(
        description=(
            "The command-line interface for the Integration Hub UI server process, "
            "that serves an index page where users can view the routes to various Spark applications."
        )
    )
    parser.add_argument(
        "-c",
        "--config",
        help="The configuration path.",
        required=True,
        type=str,
    )
    return parser.parse_args()
