from typing import Any

from pandas import DataFrame
from pydantic import BaseModel

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.api.catalog.scale_properties_endpoints import (
    ScalePropertiesMutateResult,
    ScalePropertiesStatsResult,
    ScalePropertiesWriteResult,
)
from graphdatascience.procedure_surface.api.catalog.scale_properties_session_endpoints import (
    ScalePropertiesSessionEndpoints,
)
from graphdatascience.procedure_surface.api.catalog.scaler_config import ScalerConfig
from graphdatascience.procedure_surface.api.default_values import ALL_LABELS
from graphdatascience.procedure_surface.api.estimation_result import EstimationResult
from graphdatascience.procedure_surface.api.job_handle import JobHandle
from graphdatascience.procedure_surface.arrow.node_property_endpoints import NodePropertyEndpointsHelper
from graphdatascience.session.remote_ops.write_protocols import WriteProtocol


class ScalePropertiesArrowEndpoints(ScalePropertiesSessionEndpoints):
    def __init__(
        self,
        arrow_client: AuthenticatedArrowClient,
        write_protocol: WriteProtocol | None = None,
        show_progress: bool = True,
    ):
        self._node_property_endpoints = NodePropertyEndpointsHelper(
            arrow_client, write_protocol, show_progress=show_progress
        )

    def compute(
        self,
        G: Graph,
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        concurrency: int | None = None,
        job_id: str | None = None,
    ) -> JobHandle:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_base_config(
            G,
            concurrency=concurrency,
            job_id=job_id,
            log_progress=log_progress,
            node_labels=node_labels,
            sudo=sudo,
            username=username,
            node_properties=node_properties,
            scaler=scaler_value,
        )

        return self._node_property_endpoints.run_job(G, "v2/graph.nodeProperties.scale", config)

    def mutate(
        self,
        G: Graph,
        mutate_property: str,
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        concurrency: int | None = None,
        job_id: str | None = None,
    ) -> ScalePropertiesMutateResult:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_base_config(
            G,
            concurrency=concurrency,
            job_id=job_id,
            log_progress=log_progress,
            node_labels=node_labels,
            sudo=sudo,
            node_properties=node_properties,
            scaler=scaler_value,
        )

        result = self._node_property_endpoints.run_job_and_mutate(
            "v2/graph.nodeProperties.scale", config, mutate_property
        )

        return ScalePropertiesMutateResult(**result)

    def stats(
        self,
        G: Graph,
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        concurrency: int | None = None,
        job_id: str | None = None,
    ) -> ScalePropertiesStatsResult:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_base_config(
            G,
            concurrency=concurrency,
            job_id=job_id,
            log_progress=log_progress,
            node_labels=node_labels,
            sudo=sudo,
            node_properties=node_properties,
            scaler=scaler_value,
        )

        computation_result = self._node_property_endpoints.run_job_and_get_summary(
            "v2/graph.nodeProperties.scale", config
        )

        return ScalePropertiesStatsResult(**computation_result)

    def stream(
        self,
        G: Graph,
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        concurrency: int | None = None,
        job_id: str | None = None,
    ) -> DataFrame:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_base_config(
            G,
            concurrency=concurrency,
            job_id=job_id,
            log_progress=log_progress,
            node_labels=node_labels,
            sudo=sudo,
            node_properties=node_properties,
            scaler=scaler_value,
        )

        return self._node_property_endpoints.run_job_and_stream("v2/graph.nodeProperties.scale", G, config)

    def write(
        self,
        G: Graph,
        write_property: str,
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        concurrency: int | None = None,
        job_id: str | None = None,
        write_concurrency: int | None = None,
    ) -> ScalePropertiesWriteResult:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_base_config(
            G,
            concurrency=concurrency,
            job_id=job_id,
            log_progress=log_progress,
            node_labels=node_labels,
            sudo=sudo,
            node_properties=node_properties,
            scaler=scaler_value,
        )

        result = self._node_property_endpoints.run_job_and_write(
            "v2/graph.nodeProperties.scale",
            G,
            config,
            property_overwrites=write_property,
            write_concurrency=write_concurrency,
            concurrency=concurrency,
        )

        return ScalePropertiesWriteResult(**result)

    def estimate(
        self,
        G: Graph | dict[str, Any],
        node_properties: list[str],
        scaler: str | dict[str, str | int | float] | ScalerConfig,
        node_labels: list[str] = ALL_LABELS,
        concurrency: int | None = None,
    ) -> EstimationResult:
        # Convert ScalerConfig to dict if needed
        scaler_value = scaler.model_dump() if isinstance(scaler, BaseModel) else scaler

        config = self._node_property_endpoints.create_estimate_config(
            node_labels=node_labels,
            concurrency=concurrency,
            node_properties=node_properties,
            scaler=scaler_value,
        )
        return self._node_property_endpoints.estimate("v2/graph.nodeProperties.scale.estimate", G, config)
