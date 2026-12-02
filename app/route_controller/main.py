# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Watch Spark driver Pods and reconcile each driver's UI route."""

import logging
from functools import cached_property
from pathlib import Path

from httpx2 import HTTPStatusError
from lightkube import Client
from lightkube.core.client import LabelSelector
from lightkube.core.exceptions import ApiError
from lightkube.resources.core_v1 import Pod, Service, ServiceAccount

from app.constants import (
    MANAGED_BY_LABEL,
    MANAGED_BY_SPARK8T,
    SPARK_APP_SELECTOR_LABEL,
    UI_INTEGRATION_HUB_LABEL,
)
from app.models import HTTPRoute, UIConfig
from app.route_controller.cli import parse_args
from app.route_controller.utils import get_http_route
from app.utils import (
    ServiceAccountNames,
    build_patterns,
    get_allowlist,
    is_allowed,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


class RouteController:
    """The controller that manages HTTPRoutes."""

    def __init__(self, config: UIConfig, allowlist: Path):
        self.config = config
        self.allowlist = allowlist

    @cached_property
    def client(self) -> Client:
        """Create a Kubernetes client scoped to this hub's field manager."""
        return Client(field_manager=f"spark-ui-{self.config.owner}")

    def reconcile(self, pod: Pod) -> None:
        """Keep a route only while the driver is Running, eligible, and has a UI Service."""
        assert pod.metadata and pod.metadata.namespace
        app_id = (pod.metadata.labels or {}).get(SPARK_APP_SELECTOR_LABEL)
        if not app_id:
            return
        if not (
            pod.status and pod.status.phase == "Running" and self._is_pod_eligible_for_route(pod)
        ):
            self.delete_hub_routes(pod.metadata.namespace, app_id)
            return
        if not (ui_backend := self._find_driver_ui_service(pod, app_id)):
            # Known limitation: the route is only created on a later event for this driver.
            logger.warning(
                "No driver Service found for %s/%s (%s); route not created",
                pod.metadata.namespace,
                pod.metadata.name,
                app_id,
            )
            return
        service, port = ui_backend
        route = get_http_route(self.config, pod, service, port)
        assert route.metadata and route.metadata.namespace and route.metadata.name
        self.client.apply(route, force=True)
        logger.info(
            "Reconciled Spark UI %s/%s: %s/%s/%s/",
            route.metadata.namespace,
            route.metadata.name,
            self.config.external_url,
            pod.metadata.namespace,
            app_id,
        )

    def _is_pod_eligible_for_route(self, pod: Pod) -> bool:
        """Whether the driver runs as an allowed, Spark8t-managed service account."""
        assert pod.metadata and pod.metadata.namespace
        if pod.metadata.deletionTimestamp or not pod.spec:
            return False
        namespace = pod.metadata.namespace
        account = pod.spec.serviceAccountName or "default"
        patterns = build_patterns(get_allowlist(self.allowlist))
        if not is_allowed(ServiceAccountNames(namespace, account), patterns):
            return False
        try:
            service_account = self.client.get(ServiceAccount, account, namespace=namespace)
        except ApiError as exc:
            if exc.status.code != 404:
                raise
            return False
        labels = (service_account.metadata.labels if service_account.metadata else None) or {}
        return labels.get(MANAGED_BY_LABEL) == MANAGED_BY_SPARK8T

    def _find_driver_ui_service(self, pod: Pod, app_id: str) -> tuple[Service, int] | None:
        """Resolve the actual driver Service instead of inferring its name."""
        assert pod.metadata
        for service in self.client.list(
            Service, namespace=pod.metadata.namespace, labels={SPARK_APP_SELECTOR_LABEL: app_id}
        ):
            if port := self._get_driver_ui_port(pod, service):
                return service, port
        return None

    @staticmethod
    def _get_driver_ui_port(pod: Pod, service: Service) -> int | None:
        """Find the named UI port on a Service owned by and selecting this driver."""
        assert pod.metadata
        if not service.metadata or not service.spec or service.metadata.deletionTimestamp:
            return None
        if service.metadata.namespace != pod.metadata.namespace:
            return None
        if not any(
            owner.kind == "Pod" and owner.uid == pod.metadata.uid
            for owner in service.metadata.ownerReferences or []
        ):
            return None
        selector = service.spec.selector or {}
        if not selector or not all(
            (pod.metadata.labels or {}).get(key) == value for key, value in selector.items()
        ):
            return None
        return next((p.port for p in service.spec.ports or [] if p.name == "spark-ui"), None)

    def delete_hub_routes(self, namespace: str = "*", app_id: str | None = None) -> None:
        """Delete this hub's HTTPRoutes, optionally only those of one Spark application."""
        labels: LabelSelector = {UI_INTEGRATION_HUB_LABEL: self.config.owner}
        if app_id:
            labels[SPARK_APP_SELECTOR_LABEL] = app_id
        try:
            routes = list(self.client.list(HTTPRoute, namespace=namespace, labels=labels))
        except HTTPStatusError as exc:
            # A missing CRD yields a text/plain 404, which lightkube does not wrap in ApiError.
            if exc.response.status_code == 404:
                logger.debug("HTTPRoute CRD is not installed; no routes to remove")
                return
            raise
        for route in routes:
            assert route.metadata and route.metadata.namespace and route.metadata.name
            logger.info("Removing HTTPRoute %s/%s", route.metadata.namespace, route.metadata.name)
            try:
                self.client.delete(
                    HTTPRoute, route.metadata.name, namespace=route.metadata.namespace
                )
            except ApiError as exc:
                if exc.status.code != 404:
                    raise
                logger.debug(
                    "Route already garbage-collected: %s/%s",
                    route.metadata.namespace,
                    route.metadata.name,
                )


def main() -> None:
    """Reconcile each driver's route on Pod events."""
    args = parse_args()
    config = UIConfig.from_file(Path(args.config))
    controller = RouteController(config, Path(args.allowlist))
    if not (config.external_url and config.gateway):
        logger.info("Spark UI routing disabled; removing this hub's routes")
        controller.delete_hub_routes()
        return
    # The watch first replays existing drivers as ADDED events, so no separate startup pass is needed.
    for op, pod in controller.client.watch(
        Pod, namespace="*", labels={"spark-role": "driver"}, server_timeout=args.timeout
    ):
        # A deleted driver's Service, and therefore its route, is garbage-collected.
        if op != "DELETED":
            controller.reconcile(pod)
    raise RuntimeError("Spark driver Pod watch ended unexpectedly")
