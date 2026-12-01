from __future__ import annotations

from abc import abstractmethod

from graphdatascience.procedure_surface.api.pathfinding.dag_endpoints import DagEndpoints
from graphdatascience.procedure_surface.api.pathfinding.longest_path_session_endpoints import (
    LongestPathSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.topological_sort_session_endpoints import (
    TopologicalSortSessionEndpoints,
)


class DagSessionEndpoints(DagEndpoints):
    """DAG endpoints as exposed by a GDS Session."""

    @property
    @abstractmethod
    def longest_path(self) -> LongestPathSessionEndpoints:
        """Access to Longest Path algorithm endpoints for DAGs."""
        ...

    @property
    @abstractmethod
    def topological_sort(self) -> TopologicalSortSessionEndpoints:
        """Access to Topological Sort algorithm endpoints for DAGs."""
        ...
