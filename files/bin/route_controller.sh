#!/bin/bash
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

python3 -m app.route_controller \
--config=${SPARK_UI_CONFIG} \
--allowlist=${SA_ALLOWLIST} \
--timeout=30
