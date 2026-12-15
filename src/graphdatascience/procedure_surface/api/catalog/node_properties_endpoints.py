from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from pandas import DataFrame

from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.api.base_result import BaseResult
from graphdatascience.procedure_surface.api.default_values import ALL_LABELS


class NodePropertiesEndpoints(ABC):
    @abstractmethod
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
        """
        Streams the specified node properties from the graph.

        Parameters
        ----------
        G
           Graph object to use
        node_properties
            The node properties to stream
        list_node_labels
            Whether to include node labels in the stream
        node_labels
            Filter the graph using the given node labels. Nodes with any of the given labels will be included.
        concurrency
            Number of concurrent threads to use.
        sudo
            Disable the memory guard.
        log_progress
            Display progress logging.
        username
            As an administrator, impersonate a different user for accessing their graphs.
        job_id
            Identifier for the computation.
        db_node_properties
            Retrieves additional node properties from the database and attaches them to the stream.
        Returns
        -------
        pandas.DataFrame
            The streamed node properties
        """
        pass

    @abstractmethod
    def get(
        self,
        G: Graph,
        node_properties: list[str],
        node_ids: list[int],
        *,
        node_label: str = "*",
    ) -> dict[int, dict[str, Any]]:
        """
        Retrieves the specified node properties for the given node ids.

        Parameters
        ----------
        G
            Graph object to use
        node_properties
            The node properties to retrieve
        node_ids
            Original node ids to retrieve the properties for
        node_label
            Only retrieve properties for nodes having this label. Defaults to ``*``, matching all nodes.

        Returns
        -------
        dict[int, dict[str, Any]]
            A mapping from node id to the requested properties. Nodes not matching ``node_label`` are omitted.
        """
        pass

    @abstractmethod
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
        """
        Writes the specified node properties from the graph to the database.

        Parameters
        ----------
        G
           Graph object to use
        node_properties
            Node properties to write. Can be:

            - A string representing a single property name.
            - A list of strings representing multiple property names.
            - A dictionary mapping from property names in the GDS graph to property names in the database.
        node_labels
            Filter the graph using the given node labels. Nodes with any of the given labels will be included.
        concurrency
            Number of concurrent threads to use.
        write_concurrency
            Number of concurrent threads to use for writing.
        sudo
            Disable the memory guard.
        log_progress
            Display progress logging.
        username
            As an administrator, impersonate a different user for accessing their graphs.
        job_id
            Identifier for the computation.
        Returns
        -------
        NodePropertiesWriteResult
            Execution metrics and statistics
        """
        pass

    @abstractmethod
    def drop(
        self,
        G: Graph,
        node_properties: list[str],
        *,
        fail_if_missing: bool = True,
        concurrency: int | None = None,
        username: str | None = None,
    ) -> NodePropertiesDropResult:
        """
        Drops the specified node properties from the graph.

        Parameters
        ----------
        G
            Graph object to use
        node_properties
            The node properties to drop
        fail_if_missing
            Whether to fail if any of the node properties are missing.
        concurrency
            Number of concurrent threads to use.
        username
            As an administrator, impersonate a different user for accessing their graphs.
        Returns
        -------
        NodePropertiesDropResult
            Execution metrics and statistics
        """
        pass


@dataclass
class NodePropertySpec:
    def __init__(self, node_properties: str | list[str] | dict[str, str]) -> None:
        match node_properties:
            case str():
                self._mappings = {node_properties: node_properties}
            case list():
                self._mappings = {prop: prop for prop in node_properties}
            case dict():
                self._mappings = node_properties

    def property_names(self) -> list[str]:
        return list(self._mappings.keys())

    def to_dict(self) -> dict[str, str]:
        return self._mappings.copy()


class NodePropertiesWriteResult(BaseResult):
    graph_name: str
    node_properties: list[str]
    properties_written: int
    write_millis: int
    configuration: dict[str, Any]


class NodePropertiesDropResult(BaseResult):
    graph_name: str
    node_properties: list[str]
    properties_removed: int
