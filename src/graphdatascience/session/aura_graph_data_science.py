from __future__ import annotations

from typing import Any, Literal, Tuple

import neo4j
from pandas import DataFrame

from graphdatascience.arrow_client.arrow_authentication import ArrowAuthentication
from graphdatascience.arrow_client.arrow_endpoint_version import ArrowEndpointVersion
from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.arrow_client.v2.gds_arrow_client import GdsArrowClient
from graphdatascience.error.not_available_outside_aura import NotAvailableOutsideAura
from graphdatascience.error.standalone_session_error import NotAvailableInStandaloneSessions
from graphdatascience.procedure_surface.api import ConfigEndpoints
from graphdatascience.procedure_surface.api.catalog.scale_properties_session_endpoints import (
    ScalePropertiesSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.articlerank_session_endpoints import (
    ArticleRankSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.articulationpoints_session_endpoints import (
    ArticulationPointsSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.betweenness_session_endpoints import (
    BetweennessSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.bridges_session_endpoints import (
    BridgesSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.celf_session_endpoints import (
    CelfSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.closeness_harmonic_session_endpoints import (
    ClosenessHarmonicSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.closeness_session_endpoints import (
    ClosenessSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.degree_session_endpoints import (
    DegreeSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.eigenvector_session_endpoints import (
    EigenvectorSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.hits_session_endpoints import (
    HitsSessionEndpoints,
)
from graphdatascience.procedure_surface.api.centrality.pagerank_session_endpoints import (
    PageRankSessionEndpoints,
)
from graphdatascience.procedure_surface.api.collapse_path_endpoints import CollapsePathEndpoints
from graphdatascience.procedure_surface.api.community.clique_counting_session_endpoints import (
    CliqueCountingSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.conductance_session_endpoints import (
    ConductanceSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.hdbscan_session_endpoints import (
    HdbscanSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.k1coloring_session_endpoints import (
    K1ColoringSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.kcore_session_endpoints import (
    KCoreSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.kmeans_session_endpoints import (
    KMeansSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.labelpropagation_session_endpoints import (
    LabelPropagationSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.leiden_session_endpoints import (
    LeidenSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.local_clustering_coefficient_session_endpoints import (
    LocalClusteringCoefficientSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.louvain_session_endpoints import (
    LouvainSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.maxkcut_session_endpoints import (
    MaxKCutSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.modularity_optimization_session_endpoints import (
    ModularityOptimizationSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.modularity_session_endpoints import (
    ModularitySessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.scc_session_endpoints import (
    SccSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.sllpa_session_endpoints import (
    SllpaSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.triangle_count_session_endpoints import (
    TriangleCountSessionEndpoints,
)
from graphdatascience.procedure_surface.api.community.triangles_endpoints import TrianglesEndpoints
from graphdatascience.procedure_surface.api.community.wcc_session_endpoints import (
    WccSessionEndpoints,
)
from graphdatascience.procedure_surface.api.list_progress_endpoint import ListProgressEndpoint
from graphdatascience.procedure_surface.api.model.model_catalog_endpoints import ModelCatalogEndpoints
from graphdatascience.procedure_surface.api.node_embedding.embedding_endpoints import EmbeddingEndpoints
from graphdatascience.procedure_surface.api.node_embedding.fastpath_session_endpoints import (
    FastPathSessionEndpoints,
)
from graphdatascience.procedure_surface.api.node_embedding.fastrp_session_endpoints import (
    FastRPSessionEndpoints,
)
from graphdatascience.procedure_surface.api.node_embedding.hashgnn_session_endpoints import (
    HashGNNSessionEndpoints,
)
from graphdatascience.procedure_surface.api.node_embedding.node2vec_session_endpoints import (
    Node2VecSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.all_shortest_path_session_endpoints import (
    AllShortestPathSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.bfs_session_endpoints import (
    BFSSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.dag_session_endpoints import DagSessionEndpoints
from graphdatascience.procedure_surface.api.pathfinding.dfs_session_endpoints import (
    DFSSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.k_spanning_tree_session_endpoints import (
    KSpanningTreeSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.max_flow_session_endpoints import (
    MaxFlowSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.prize_steiner_tree_session_endpoints import (
    PrizeSteinerTreeSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.random_walk_session_endpoints import (
    RandomWalkSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.shortest_path_session_endpoints import (
    ShortestPathSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.single_source_bellman_ford_session_endpoints import (
    BellmanFordSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.spanning_tree_session_endpoints import (
    SpanningTreeSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pathfinding.steiner_tree_session_endpoints import (
    SteinerTreeSessionEndpoints,
)
from graphdatascience.procedure_surface.api.pipeline import PipelineEndpoints
from graphdatascience.procedure_surface.api.similarity.knn_session_endpoints import (
    KnnSessionEndpoints,
)
from graphdatascience.procedure_surface.api.similarity.node_similarity_session_endpoints import (
    NodeSimilaritySessionEndpoints,
)
from graphdatascience.procedure_surface.api.similarity.similarity_functions import SimilarityFunctions
from graphdatascience.procedure_surface.api.topological_link_prediction_endpoints import (
    TopologicalLinkPredictionEndpoints,
)
from graphdatascience.procedure_surface.api.util_endpoints import UtilEndpoints
from graphdatascience.procedure_surface.arrow.catalog.catalog_arrow_endpoints import CatalogArrowEndpoints
from graphdatascience.procedure_surface.arrow.catalog.scale_properties_arrow_endpoints import (
    ScalePropertiesArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.centrality.articlerank_arrow_endpoints import ArticleRankArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.articulationpoints_arrow_endpoints import (
    ArticulationPointsArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.centrality.betweenness_arrow_endpoints import BetweennessArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.bridges_arrow_endpoints import BridgesArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.celf_arrow_endpoints import CelfArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.closeness_arrow_endpoints import ClosenessArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.closeness_harmonic_arrow_endpoints import (
    ClosenessHarmonicArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.centrality.degree_arrow_endpoints import DegreeArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.eigenvector_arrow_endpoints import EigenvectorArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.hits_arrow_endpoints import HitsArrowEndpoints
from graphdatascience.procedure_surface.arrow.centrality.pagerank_arrow_endpoints import PageRankArrowEndpoints
from graphdatascience.procedure_surface.arrow.collapse_path_arrow_endpoints import CollapsePathArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.clique_counting_arrow_endpoints import (
    CliqueCountingArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.community.conductance_arrow_endpoints import ConductanceArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.hdbscan_arrow_endpoints import HdbscanArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.k1coloring_arrow_endpoints import K1ColoringArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.kcore_arrow_endpoints import KCoreArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.kmeans_arrow_endpoints import KMeansArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.labelpropagation_arrow_endpoints import (
    LabelPropagationArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.community.leiden_arrow_endpoints import LeidenArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.local_clustering_coefficient_arrow_endpoints import (
    LocalClusteringCoefficientArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.community.louvain_arrow_endpoints import LouvainArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.maxkcut_arrow_endpoints import MaxKCutArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.modularity_arrow_endpoints import ModularityArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.modularity_optimization_arrow_endpoints import (
    ModularityOptimizationArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.community.scc_arrow_endpoints import SccArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.sllpa_arrow_endpoints import SllpaArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.triangle_count_arrow_endpoints import (
    TriangleCountArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.community.triangles_arrow_endpoints import TrianglesArrowEndpoints
from graphdatascience.procedure_surface.arrow.community.wcc_arrow_endpoints import WccArrowEndpoints
from graphdatascience.procedure_surface.arrow.config_arrow_endpoints import ConfigArrowEndpoints
from graphdatascience.procedure_surface.arrow.jobs_arrow_endpoints import JobsArrowEndpoints
from graphdatascience.procedure_surface.arrow.list_progress_arrow_endpoint import ListProgressArrowEndpoint
from graphdatascience.procedure_surface.arrow.model.model_catalog_arrow_endpoints import (
    ModelCatalogArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.embedding_arrow_endpoints import EmbeddingArrowEndpoints
from graphdatascience.procedure_surface.arrow.node_embedding.fastpath_arrow_endpoints import FastPathArrowEndpoints
from graphdatascience.procedure_surface.arrow.node_embedding.fastrp_arrow_endpoints import FastRPArrowEndpoints
from graphdatascience.procedure_surface.arrow.node_embedding.graphsage_predict_arrow_endpoints import (
    GraphSagePredictArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.graphsage_session_endpoints import (
    GraphSageSessionEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.graphsage_supervised_arrow_endpoints import (
    GraphSageSupervisedArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.graphsage_train_arrow_endpoints import (
    GraphSageTrainArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.graphsage_unsupervised_arrow_endpoints import (
    GraphSageUnsupervisedArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.node_embedding.hashgnn_arrow_endpoints import HashGNNArrowEndpoints
from graphdatascience.procedure_surface.arrow.node_embedding.node2vec_arrow_endpoints import Node2VecArrowEndpoints
from graphdatascience.procedure_surface.arrow.pathfinding.all_shortest_path_arrow_endpoints import (
    AllShortestPathArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.bfs_arrow_endpoints import BFSArrowEndpoints
from graphdatascience.procedure_surface.arrow.pathfinding.dag_arrow_endpoints import DagArrowEndpoints
from graphdatascience.procedure_surface.arrow.pathfinding.dfs_arrow_endpoints import DFSArrowEndpoints
from graphdatascience.procedure_surface.arrow.pathfinding.k_spanning_tree_arrow_endpoints import (
    KSpanningTreeArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.max_flow_arrow_endpoints import MaxFlowArrowEndpoints
from graphdatascience.procedure_surface.arrow.pathfinding.prize_steiner_tree_arrow_endpoints import (
    PrizeSteinerTreeArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.random_walk_arrow_endpoints import (
    RandomWalkArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.shortest_path_arrow_endpoints import (
    ShortestPathArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.single_source_bellman_ford_arrow_endpoints import (
    BellmanFordArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.spanning_tree_arrow_endpoints import (
    SpanningTreeArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pathfinding.steiner_tree_arrow_endpoints import (
    SteinerTreeArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.pipeline.pipeline_arrow_endpoints import (
    PipelineArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.similarity.knn_arrow_endpoints import KnnArrowEndpoints
from graphdatascience.procedure_surface.arrow.similarity.node_similarity_arrow_endpoints import (
    NodeSimilarityArrowEndpoints,
)
from graphdatascience.procedure_surface.arrow.util_arrow_endpoints import UtilArrowEndpoints
from graphdatascience.procedure_surface.cypher.topological_link_prediction_cypher_endpoints import (
    TopologicalLinkPredictionCypherEndpoints,
)
from graphdatascience.query_runner import QueryRunner
from graphdatascience.query_runner.neo4j_query_runner import Neo4jQueryRunner
from graphdatascience.query_runner.query_mode import QueryMode
from graphdatascience.query_runner.query_type import QueryType
from graphdatascience.session.dbms_connection_info import DbmsConnectionInfo
from graphdatascience.session.graph_mapping_context import GraphMappingContext
from graphdatascience.session.remote_ops.write_protocols import WriteProtocol
from graphdatascience.session.session_lifecycle_manager import LifecycleManager

SUPPORTED_CLIENT_ARROW_VERSIONS = {ArrowEndpointVersion.V2}


class AuraGraphDataScience:
    """
    Primary API class for interacting with Neo4j database + Graph Data Science Session.
    Always bind this object to a variable called `gds`.
    """

    @classmethod
    def create(
        cls,
        session_connection_info: str | Tuple[str, int],
        arrow_authentication: ArrowAuthentication | None,
        db_endpoint: Neo4jQueryRunner | DbmsConnectionInfo | None,
        session_lifecycle_manager: LifecycleManager,
        encrypted: bool = True,
        arrow_client_options: dict[str, Any] | None = None,
        bookmarks: neo4j.Bookmarks | None = None,
        show_progress: bool = True,
        graph_mapping_context: GraphMappingContext | None = None,
    ) -> AuraGraphDataScience:
        authenticated_arrow_client = AuthenticatedArrowClient(
            session_connection_info,
            auth=arrow_authentication,
            encrypted=encrypted,
            arrow_client_options=arrow_client_options,
            health_check=session_lifecycle_manager,
        )

        db_query_runner: Neo4jQueryRunner | None = None
        if db_endpoint is not None:
            if isinstance(db_endpoint, Neo4jQueryRunner):
                db_query_runner = db_endpoint
            else:
                db_query_runner = Neo4jQueryRunner.create_for_db(
                    db_endpoint.get_uri(),
                    db_endpoint.get_auth(),
                    aura_ds=True,
                    show_progress=False,
                    database=db_endpoint.database,
                )
            db_query_runner.set_bookmarks(bookmarks)

        ArrowEndpointVersion.check_version_compatibility(SUPPORTED_CLIENT_ARROW_VERSIONS, authenticated_arrow_client)

        return cls(
            authenticated_arrow_client,
            db_query_runner,
            session_lifecycle_manager=session_lifecycle_manager,
            show_progress=show_progress,
            graph_mapping_context=graph_mapping_context,
        )

    def __init__(
        self,
        authenticated_arrow_client: AuthenticatedArrowClient,
        db_query_runner: QueryRunner | None,
        session_lifecycle_manager: LifecycleManager,
        show_progress: bool = True,
        graph_mapping_context: GraphMappingContext | None = None,
    ):
        self._authenticated_arrow_client = authenticated_arrow_client
        self._db_query_runner = db_query_runner
        self._write_protocol: WriteProtocol | None = None
        if db_query_runner:
            self._write_protocol = WriteProtocol.select(authenticated_arrow_client, db_query_runner)
        self._session_lifecycle_manager = session_lifecycle_manager
        self._show_progress = show_progress
        self._graph_mapping_context = graph_mapping_context

    @property
    def graph(self) -> CatalogArrowEndpoints:
        """
        Return graph-related endpoints for graph management.
        """
        return CatalogArrowEndpoints(
            self._authenticated_arrow_client,
            self._db_query_runner,
            show_progress=self._show_progress,
            graph_mapping_context=self._graph_mapping_context,
        )

    @property
    def model(self) -> ModelCatalogEndpoints:
        """
        Return model-related endpoints for model management.
        """
        return ModelCatalogArrowEndpoints(self._authenticated_arrow_client)

    @property
    def config(self) -> ConfigEndpoints:
        """
        Return configuration-related endpoints.
        """
        return ConfigArrowEndpoints(self._authenticated_arrow_client)

    @property
    def util(self) -> UtilEndpoints:
        """
        Return utility endpoints.
        """
        return UtilArrowEndpoints(self._authenticated_arrow_client, self._db_query_runner)

    @property
    def list_progress(self) -> ListProgressEndpoint:
        """
        Return system-related endpoints.
        """
        return ListProgressArrowEndpoint(self._authenticated_arrow_client)

    @property
    def jobs(self) -> JobsArrowEndpoints:
        """
        Return endpoints for inspecting and controlling jobs (get/list).
        """
        return JobsArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def collapse_path(self) -> CollapsePathEndpoints:
        """
        Return endpoints for collapsing relationship paths.
        """
        return CollapsePathArrowEndpoints(self._authenticated_arrow_client, show_progress=self._show_progress)

    @property
    def topological_link_prediction(self) -> TopologicalLinkPredictionEndpoints:
        """
        Return endpoints for topological link prediction functions.

        The functions are evaluated via the Cypher surface of the AuraDB the
        session is attached to. They are not available in standalone sessions,
        or when the session is not attached to an AuraDB.
        """
        if self._db_query_runner is None:
            raise NotAvailableInStandaloneSessions("Topological link prediction")

        if not self._db_query_runner.hosted_in_aura:
            raise NotAvailableOutsideAura("Topological link prediction")

        return TopologicalLinkPredictionCypherEndpoints(self._db_query_runner)

    ## Algorithms

    @property
    def all_shortest_paths(self) -> AllShortestPathSessionEndpoints:
        """
        Return endpoints for the all shortest paths algorithm.
        """
        return AllShortestPathArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def article_rank(self) -> ArticleRankSessionEndpoints:
        """
        Return endpoints for the article rank algorithm.
        """
        return ArticleRankArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def bfs(self) -> BFSSessionEndpoints:
        """
        Return endpoints for the Breadth First Search (BFS) algorithm.
        """
        return BFSArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def dfs(self) -> DFSSessionEndpoints:
        """
        Return endpoints for the Depth First Search (DFS) algorithm.
        """
        return DFSArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def articulation_points(self) -> ArticulationPointsSessionEndpoints:
        """
        Return endpoints for the articulation points algorithm.
        """
        return ArticulationPointsArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def hits(self) -> HitsSessionEndpoints:
        """
        Return endpoints for the HITS algorithm.
        """
        return HitsArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def betweenness_centrality(self) -> BetweennessSessionEndpoints:
        """
        Return endpoints for the betweenness centrality algorithm.
        """
        return BetweennessArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def betweenness(self) -> BetweennessSessionEndpoints:
        """
        Return endpoints for the betweenness centrality algorithm.
        """
        return self.betweenness_centrality

    @property
    def bridges(self) -> BridgesSessionEndpoints:
        """
        Return endpoints for the bridges algorithm.
        """
        return BridgesArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def bellman_ford(self) -> BellmanFordSessionEndpoints:
        """
        Return endpoints for the single source Bellman-Ford algorithm.
        """
        return BellmanFordArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def clique_counting(self) -> CliqueCountingSessionEndpoints:
        """
        Return endpoints for the clique counting algorithm.
        """
        return CliqueCountingArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def conductance(self) -> ConductanceSessionEndpoints:
        """
        Return endpoints for the conductance algorithm.
        """
        return ConductanceArrowEndpoints(self._authenticated_arrow_client, show_progress=self._show_progress)

    @property
    def modularity(self) -> ModularitySessionEndpoints:
        """
        Return endpoints for the modularity algorithm.
        """
        return ModularityArrowEndpoints(self._authenticated_arrow_client, show_progress=self._show_progress)

    @property
    def closeness_centrality(self) -> ClosenessSessionEndpoints:
        """
        Return endpoints for the closeness centrality algorithm.
        """
        return ClosenessArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def closeness(self) -> ClosenessSessionEndpoints:
        """
        Return endpoints for the closeness centrality algorithm.
        """
        return self.closeness_centrality

    @property
    def dag(self) -> DagSessionEndpoints:
        """
        Return endpoints for Directed Acyclic Graph (DAG) algorithms.
        """
        return DagArrowEndpoints(self._authenticated_arrow_client, show_progress=self._show_progress)

    @property
    def degree_centrality(self) -> DegreeSessionEndpoints:
        """
        Return endpoints for the degree centrality algorithm.
        """
        return DegreeArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def degree(self) -> DegreeSessionEndpoints:
        """
        Return endpoints for the degree centrality algorithm.
        """
        return self.degree_centrality

    @property
    def eigenvector_centrality(self) -> EigenvectorSessionEndpoints:
        """
        Return endpoints for the eigenvector centrality algorithm.
        """
        return EigenvectorArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def eigenvector(self) -> EigenvectorSessionEndpoints:
        """
        Return endpoints for the eigenvector centrality algorithm.
        """
        return self.eigenvector_centrality

    @property
    def embedding(self) -> EmbeddingEndpoints:
        """
        Return endpoints for embedding train, predict, and encode procedures.
        """
        return EmbeddingArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def fast_path(self) -> FastPathSessionEndpoints:
        """
        Return endpoints for the FastPath algorithm.
        """
        return FastPathArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def fast_rp(self) -> FastRPSessionEndpoints:
        """
        Return endpoints for the fast RP algorithm.
        """
        return FastRPArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def graph_sage(self) -> GraphSageSessionEndpoints:
        """
        Return endpoints for the GraphSage algorithm.
        """
        return GraphSageSessionEndpoints(
            train_endpoints=GraphSageTrainArrowEndpoints(
                self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
            ),
            predict_endpoints=GraphSagePredictArrowEndpoints(
                self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
            ),
            catalog_endpoints=self.model,
            unsupervised_endpoints=GraphSageUnsupervisedArrowEndpoints(
                self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
            ),
            supervised_endpoints=GraphSageSupervisedArrowEndpoints(
                self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
            ),
        )

    @property
    def harmonic_centrality(self) -> ClosenessHarmonicSessionEndpoints:
        """
        Return endpoints for the harmonic centrality algorithm.
        """
        return ClosenessHarmonicArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def harmonic(self) -> ClosenessHarmonicSessionEndpoints:
        """
        Return endpoints for the harmonic centrality algorithm.
        """
        return self.harmonic_centrality

    @property
    def hash_gnn(self) -> HashGNNSessionEndpoints:
        """
        Return endpoints for the HashGNN algorithm.
        """
        return HashGNNArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def hdbscan(self) -> HdbscanSessionEndpoints:
        """
        Return endpoints for the HDBSCAN algorithm.
        """
        return HdbscanArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def influence_maximization_celf(self) -> CelfSessionEndpoints:
        """
        Return endpoints for the influence maximization CELF algorithm.
        """
        return CelfArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def k1_coloring(self) -> K1ColoringSessionEndpoints:
        """
        Return endpoints for the K1 coloring algorithm.
        """
        return K1ColoringArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def k_core_decomposition(self) -> KCoreSessionEndpoints:
        """
        Return endpoints for the K-core decomposition algorithm.
        """
        return KCoreArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def kcore(self) -> KCoreSessionEndpoints:
        """
        Return endpoints for the K-core decomposition algorithm.
        """
        return self.k_core_decomposition

    @property
    def kmeans(self) -> KMeansSessionEndpoints:
        """
        Return endpoints for the K-means algorithm.
        """
        return KMeansArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def knn(self) -> KnnSessionEndpoints:
        """
        Return endpoints for the K-nearest neighbors algorithm.
        """
        return KnnArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def k_spanning_tree(self) -> KSpanningTreeSessionEndpoints:
        """
        Return endpoints for the K-spanning tree algorithm.
        """
        return KSpanningTreeArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def label_propagation(self) -> LabelPropagationSessionEndpoints:
        """
        Return endpoints for the label propagation algorithm.
        """
        return LabelPropagationArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def leiden(self) -> LeidenSessionEndpoints:
        """
        Return endpoints for the Leiden algorithm.
        """
        return LeidenArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def max_flow(self) -> MaxFlowSessionEndpoints:
        """
        Return endpoints for the Max Flow algorithm.
        """
        return MaxFlowArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def local_clustering_coefficient(self) -> LocalClusteringCoefficientSessionEndpoints:
        """
        Return endpoints for the local clustering coefficient algorithm.
        """
        return LocalClusteringCoefficientArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def louvain(self) -> LouvainSessionEndpoints:
        """
        Return endpoints for the Louvain algorithm.
        """
        return LouvainArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def max_k_cut(self) -> MaxKCutSessionEndpoints:
        """
        Return endpoints for the Max K-cut algorithm.
        """
        return MaxKCutArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def modularity_optimization(self) -> ModularityOptimizationSessionEndpoints:
        """
        Return endpoints for the modularity optimization algorithm.
        """
        return ModularityOptimizationArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def node2vec(self) -> Node2VecSessionEndpoints:
        """
        Return endpoints for the Node2Vec algorithm.
        """
        return Node2VecArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def node_similarity(self) -> NodeSimilaritySessionEndpoints:
        """
        Return endpoints for the node similarity algorithm.
        """
        return NodeSimilarityArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def similarity(self) -> SimilarityFunctions:
        """
        Return similarity functions computed client-side.
        """
        return SimilarityFunctions()

    @property
    def page_rank(self) -> PageRankSessionEndpoints:
        """
        Return endpoints for the PageRank algorithm.
        """
        return PageRankArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def prize_steiner_tree(self) -> PrizeSteinerTreeSessionEndpoints:
        """
        Return endpoints for the prize-collecting Steiner tree algorithm.
        """
        return PrizeSteinerTreeArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def random_walk(self) -> RandomWalkSessionEndpoints:
        """
        Return endpoints for the Random Walk algorithm.
        """
        return RandomWalkArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def scc(self) -> SccSessionEndpoints:
        """
        Return endpoints for the strongly connected components algorithm.
        """
        return SccArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def scale_properties(self) -> ScalePropertiesSessionEndpoints:
        """
        Return endpoints for scaling node properties.
        """
        return ScalePropertiesArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def shortest_path(self) -> ShortestPathSessionEndpoints:
        """
        Return endpoints for the shortest path algorithm.
        """
        return ShortestPathArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def spanning_tree(self) -> SpanningTreeSessionEndpoints:
        """
        Return endpoints for the spanning tree algorithm.
        """
        return SpanningTreeArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def steiner_tree(self) -> SteinerTreeSessionEndpoints:
        """
        Return endpoints for the Steiner tree algorithm.
        """
        return SteinerTreeArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def sllpa(self) -> SllpaSessionEndpoints:
        """
        Return endpoints for the speaker-listener label propagation algorithm.
        """
        return SllpaArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def triangle_count(self) -> TriangleCountSessionEndpoints:
        """
        Return endpoints for the triangle count algorithm.
        """
        return TriangleCountArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def pipeline(self) -> PipelineEndpoints:
        """
        Return endpoints for pipeline procedures.
        """
        return PipelineArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    @property
    def triangles(self) -> TrianglesEndpoints:
        """
        Return endpoint for the triangles algorithm.
        """
        return TrianglesArrowEndpoints(self._authenticated_arrow_client, show_progress=self._show_progress)

    @property
    def wcc(self) -> WccSessionEndpoints:
        """
        Return endpoints for the weakly connected components algorithm.
        """
        return WccArrowEndpoints(
            self._authenticated_arrow_client, self._write_protocol, show_progress=self._show_progress
        )

    def verify_connectivity(self) -> None:
        """
        Verifies that Aura Graph Analytics Session is ready and the connection to the Aura Graph Analytics Session can be established.
        Also verifies the connection to the Neo4j database, if specified.

        :raises Exception: if the session is not running anymore, the session cannot be reached or the database driver cannot connect to the remote.
        """
        self._session_lifecycle_manager.verify_health()
        self._verify_session_connectivity()
        self._verify_db_connectivity()

    def run_cypher(
        self,
        query: str,
        params: dict[str, Any] | None = None,
        database: str | None = None,
        mode: QueryMode | Literal["READ", "WRITE"] = QueryMode.WRITE,
        auto_commit: bool = False,
    ) -> DataFrame:
        """
        Run a Cypher query against the Neo4j database.

        Parameters
        ----------
        query: str
            the Cypher query
        params: dict[str, Any]
            parameters to the query
        database: str
            the database on which to run the query
        mode
            the query mode to use. Set based on the operation performed in the query.
        auto_commit: bool
            run the query in an auto-commit transaction. This is required for queries using `CALL { ... } IN TRANSACTIONS`.

        Returns
        -------
        pandas.DataFrame
            The query result as a DataFrame
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Running Cypher queries")

        mode = QueryMode.of(mode)

        if auto_commit:
            return self._db_query_runner.run_cypher(
                query, QueryType.USER_DIRECTED, params, database, mode, custom_error=False
            )

        return self._db_query_runner.run_retryable_cypher(
            query, QueryType.USER_DIRECTED, params, database, custom_error=False, mode=mode
        )

    def arrow_client(self) -> GdsArrowClient:
        """
        Returns a GdsArrowClient that is authenticated to communicate with the Aura Graph Analytics Session.
        This client can be used to get direct access to the specific session's Arrow Flight server.

        Returns
        -------
        GdsArrowClient
            A GdsArrowClient
        -------

        """
        return GdsArrowClient(self._authenticated_arrow_client)

    def set_database(self, database: str) -> None:
        """
        Set the database which cypher queries are run against.

        Parameters
        -------
        database: str
            The name of the database to run queries against.
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Setting the database")
        self._db_query_runner.set_database(database)

    def set_bookmarks(self, bookmarks: neo4j.Bookmarks | None) -> None:
        """
        Set Neo4j bookmarks to require a certain state before the next query gets executed

        Parameters
        ----------
        bookmarks: neo4j.Bookmarks | None
            The Neo4j bookmarks defining the required state
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Setting bookmarks")
        self._db_query_runner.set_bookmarks(bookmarks)

    def set_show_progress(self, show_progress: bool) -> None:
        """
        Set whether to show progress for running procedures.

        Parameters
        ----------
        show_progress: bool
            Whether to show progress for procedures.
        """
        self._show_progress = show_progress
        if self._db_query_runner:
            self._db_query_runner.set_show_progress(show_progress)

    def database(self) -> str | None:
        """
        Get the database which cypher queries are run against.

        Returns
        -------
        str | None
            The name of the database.
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Getting the database")
        return self._db_query_runner.database()

    def db_driver(self) -> neo4j.Driver:
        """
        Get the Neo4j driver used by this client to communicate with the Neo4j DBMS.

        This is mainly useful when the `run_cypher()` API is too simple for a use case,
        as the driver allows full control over sessions and transactions.

        If the driver was created by this client, it is closed by `close()`, after which it is unusable.
        A driver passed in by the user via `DbmsConnectionInfo(driver=...)` is never closed by this client.

        Returns
        -------
        neo4j.Driver
            The Neo4j driver used by this client.
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Getting the Neo4j driver")
        return self._db_query_runner.db_driver()

    def bookmarks(self) -> neo4j.Bookmarks | None:
        """
        Get the Neo4j bookmarks defining the currently required states for cypher queries to execute

        Returns
        -------
        neo4j.Bookmarks | None
            The Neo4j bookmarks defining the currently required state.
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Getting bookmarks")
        return self._db_query_runner.bookmarks()

    def last_bookmarks(self) -> neo4j.Bookmarks | None:
        """
        Get the Neo4j bookmarks defining the state following the most recently called query

        Returns
        -------
        neo4j.Bookmarks | None
            The Neo4j bookmarks defining the state following the most recently called query.
        """
        if not self._db_query_runner:
            raise NotAvailableInStandaloneSessions("Getting last bookmarks")
        return self._db_query_runner.last_bookmarks()

    def delete(self) -> bool:
        """
        Delete a GDS session.
        """
        self.close()
        return self._session_lifecycle_manager.delete()

    def close(self) -> None:
        """
        Close the GraphDataScience object and release any resources held by it.
        """
        self._authenticated_arrow_client.close()
        if self._db_query_runner:
            self._db_query_runner.close()

    def _verify_session_connectivity(self) -> None:
        """
        Verify connectivity to the Aura Graph Analytics session.

        :raises Exception: If the Aura Graph Analytics Session is unreachable
        """
        self._authenticated_arrow_client.request_token()

    def _verify_db_connectivity(self) -> None:
        """
        Verify connectivity to the Neo4j database.
        """
        if self._db_query_runner and isinstance(self._db_query_runner, Neo4jQueryRunner):
            self._db_query_runner.verify_connectivity()
