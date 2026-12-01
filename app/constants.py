#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""The constants module."""

TIMEOUT_DEFAULT_SECONDS = 30
MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY_SPARK8T = "spark8t"
MANAGED_BY_INTEGRATION_HUB = "integration-hub"

# Labels used to identify all authorization policies owned by a single workload
# service account, so they can be deleted by selector regardless of the current
# client application list or whether the service mesh is enabled.
WORKLOAD_NAMESPACE_LABEL = "spark.canonical.com/workload-namespace"
WORKLOAD_SERVICE_ACCOUNT_LABEL = "spark.canonical.com/workload-service-account"

# Labels used to identify the client application a per-relation authorization policy
# belongs to, so a single relation's policies can be computed and cleaned up precisely.
CLIENT_APP_NAMESPACE_LABEL = "spark.canonical.com/client-app-namespace"
CLIENT_APP_SERVICE_ACCOUNT_LABEL = "spark.canonical.com/client-app-service-account"


SPARK_APP_SELECTOR_LABEL = "spark-app-selector"
SPARK_APP_NAME_LABEL = "spark-app-name"
SPARK_APP_NAME_ANNOTATION = "spark.canonical.com/spark-app-name"

UI_INTEGRATION_HUB_LABEL = "spark.canonical.com/ui-integration-hub"
SPARK_UI_SERVER_BIND_HOST = "0.0.0.0"
SPARK_UI_SERVER_BIND_PORT = 8080
