from typing import Any

from pandas import DataFrame

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.arrow_client.v2.data_mapper_utils import deserialize_single
from graphdatascience.arrow_client.v2.job_client import JobClient
from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.api.catalog.node_properties_endpoints import (
    NodePropertiesDropResult,
    NodePropertiesEndpoints,
    NodePropertiesWriteResult,
    NodePropertySpec,
)
from graphdatascience.procedure_surface.api.default_values import ALL_LABELS
from graphdatascience.procedure_surface.api.write_job_handle import WriteJobHandle
from graphdatascience.procedure_surface.arrow.node_property_endpoints import NodePropertyEndpointsHelper
from graphdatascience.procedure_surface.arrow.stream_result_mapper import apply_stream_mapper
from graphdatascience.procedure_surface.utils.config_converter import ConfigConverter
from graphdatascience.procedure_surface.utils.result_utils import join_db_node_properties
from graphdatascience.query_runner.query_runner import QueryRunner
from graphdatascience.query_runner.termination_flag import TerminationFlag
from graphdatascience.session.remote_ops.write_protocols import WriteProtocol
from graphdatascience.utils import as_list


class NodePropertiesArrowEndpoints(NodePropertiesEndpoints):
    def __init__(
        self,
        arrow_client: AuthenticatedArrowClient,
        query_runner: QueryRunner | None = None,
        show_progress: bool = True,
    ):
        self._arrow_client = arrow_client
        self._query_runner = query_runner
        self._write_protocol: WriteProtocol | None = (
            WriteProtocol.select(arrow_client, query_runner) if query_runner is not None else None
        )
        self._node_property_endpoints = NodePropertyEndpointsHelper(
            arrow_client, self._write_protocol, show_progress=show_progress
        )
        self._show_progress = show_progress

    def stream(
        self,
        G: Graph,
        node_properties: str | list[str],
        *,
        list_node_labels: bool | None = False,
        node_labels: list[str] = ALL_LABELS,
        concurrency: int | None = None,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        job_id: str | None = None,
        db_node_properties: list[str] | None = None,
    ) -> DataFrame:
        has_db_properties = (db_node_properties is not None) and (len(db_node_properties) > 0)

        if has_db_properties and self._query_runner is None:
            raise ValueError("The option `db_node_properties` is only available if a database connection is provided.")

        normalized_properties = as_list(node_properties)

        config = ConfigConverter.convert_to_gds_config(
            graph_name=G.name(),
            node_properties=normalized_properties,
            list_node_labels=list_node_labels,
            node_labels=node_labels,
            concurrency=concurrency,
            sudo=sudo,
            log_progress=log_progress,
            username=username,
            job_id=job_id,
        )

        job_id = JobClient.run_job(self._arrow_client, "v2/graph.nodeProperties.stream", config)
        result = apply_stream_mapper(
            "v2/graph.nodeProperties.stream", JobClient.stream_results(self._arrow_client, G.name(), job_id)
        )

        if has_db_properties:
            return join_db_node_properties(result, db_node_properties, self._query_runner)  # type: ignore

        return result

    def get(
        self,
        G: Graph,
        node_properties: list[str],
        node_ids: list[int],
        *,
        node_label: str = "*",
    ) -> dict[int, dict[str, Any]]:
        config = ConfigConverter.convert_to_gds_config(
            graph_name=G.name(),
            node_properties=node_properties,
            node_ids=node_ids,
            node_label=node_label,
        )
        result = self._arrow_client.do_action_with_retry("v2/graph.nodeProperties.get", config)
        properties_by_node_id = deserialize_single(result)

        return {int(node_id): properties for node_id, properties in properties_by_node_id.items()}

    def write(
        self,
        G: Graph,
        node_properties: str | list[str] | dict[str, str],
        *,
        node_labels: list[str] = ALL_LABELS,
        concurrency: int | None = None,
        write_concurrency: int | None = None,
        sudo: bool = False,
        log_progress: bool = True,
        username: str | None = None,
        job_id: str | None = None,
    ) -> NodePropertiesWriteResult:
        if self._write_protocol is None:
            raise ValueError("Write back is only available if a database connection is provided.")

        node_property_spec = NodePropertySpec(node_properties)

        config = ConfigConverter.convert_to_gds_config(
            graph_name=G.name(),
            node_properties=node_property_spec.property_names(),
            node_labels=node_labels,
            concurrency=concurrency,
            sudo=sudo,
            log_progress=log_progress,
            username=username,
            job_id=job_id,
        )

        job_id = JobClient.run_job(self._arrow_client, "v2/graph.nodeProperties.stream", config)

        write_job = WriteJobHandle.create(
            self._write_protocol,
            G.name(),
            job_id,
            TerminationFlag.create(),
            concurrency=write_concurrency if write_concurrency is not None else concurrency,
            property_overwrites=node_property_spec.to_dict(),
            log_progress=self._show_progress and log_progress,
        )
        write_result = write_job.result(wait=True)

        return NodePropertiesWriteResult(
            graphName=G.name(),
            nodeProperties=node_property_spec.property_names(),
            propertiesWritten=write_result.written_node_properties,
            writeMillis=write_result.write_millis,
            configuration=config,
        )

    def drop(
        self,
        G: Graph,
        node_properties: list[str],
        *,
        fail_if_missing: bool = True,
        concurrency: int | None = None,
        username: str | None = None,
    ) -> NodePropertiesDropResult:
        config = ConfigConverter.convert_to_gds_config(
            graph_name=G.name(),
            node_properties=node_properties,
            fail_if_missing=fail_if_missing,
            concurrency=concurrency,
            username=username,
        )
        result = self._arrow_client.do_action_with_retry("v2/graph.nodeProperties.drop", config)
        deserialized_result = deserialize_single(result)

        return NodePropertiesDropResult(**deserialized_result)
