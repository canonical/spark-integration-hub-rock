#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""A Spark job that keeps its driver alive indefinitely.

Used by integration tests that need the driver pod to stay in the
"Running" phase while assertions (e.g. HTTPRoute creation) are performed.
The job runs until the driver pod is deleted externally.
"""

import time

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test-long-running-job").getOrCreate()

# Touch the cluster so an executor is scheduled if needed, then idle until killed.
spark.sparkContext.parallelize(range(1), 1).count()

while True:
    time.sleep(10)
