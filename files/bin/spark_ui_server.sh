#!/bin/bash
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

python3 -m app.ui_server \
--config=${SPARK_UI_CONFIG}
