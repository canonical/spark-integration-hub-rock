#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Module entrypoint for the Integration Hub watcher process."""

from app.service_account_watcher.main import main

if __name__ == "__main__":
    main()
