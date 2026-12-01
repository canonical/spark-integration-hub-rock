#!/bin/bash
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

python3 -m app.ui_server \
--app-name=integration-hub-ui-server \
--config=${SPARK_UI_CONFIG} \
--timeout=30
