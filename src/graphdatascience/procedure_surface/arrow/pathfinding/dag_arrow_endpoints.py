from __future__ import annotations

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.procedure_surface.api.pathfinding.dag_session_endpoints import DagSessionEndpoints
from graphdatascience.procedure_surface.api.pathfinding.longest_path_session_endpoints import (
    LongestPathSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.topological_sort_session_endpoints import (
    TopologicalSortSessionEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.longest_path_arrow_endpoints import (
    LongestPathArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.topological_sort_arrow_endpoints import (
    TopologicalSortArrowEndpoints,
)


class DagArrowEndpoints(DagSessionEndpoints):
    def __init__(
        self,
        arrow_client: AuthenticatedArrowClient,
        show_progress: bool = False,
    ):
        self._longest_path = LongestPathArrowEndpoints(arrow_client, show_progress)
        self._topological_sort = TopologicalSortArrowEndpoints(arrow_client, show_progress)

    @property
    def longest_path(self) -> LongestPathSessionEndpoints:
        return self._longest_path

    @property
    def topological_sort(self) -> TopologicalSortSessionEndpoints:
        return self._topological_sort
