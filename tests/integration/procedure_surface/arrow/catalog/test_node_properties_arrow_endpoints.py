from typing import Generator

import pytest

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.api.catalog.node_property_endpoints import NodePropertyEndpoints
from graphdatascience.procedure_surface.arrow.catalog.node_properties_arrow_endpoints import (
    NodePropertiesArrowEndpoints,
)
from graphdatascience.query_runner import QueryRunner, QueryType
from tests.integration.procedure_surface.arrow.graph_creation_helper import (
    create_graph,
    create_graph_from_db,
)


@pytest.fixture
def sample_graph(arrow_client: AuthenticatedArrowClient) -> Generator[Graph, None, None]:
    gdl = """
        CREATE
        (a: Node {prop1: 1, prop2: 42.0}),
        (b: Node {prop1: 2, prop2: 43.0}),
        (c: Node {prop1: 3, prop2: 44.0})
    """

    with create_graph(arrow_client, "g", gdl) as G:
        yield G


@pytest.fixture
def db_graph(arrow_client: AuthenticatedArrowClient, query_runner: QueryRunner) -> Generator[Graph, None, None]:
    graph_data = """
        CREATE
        (a: Node {prop1: 1, prop2: 42.0}),
        (b: Node {prop1: 2, prop2: 43.0}),
        (c: Node {prop1: 3, prop2: 44.0})
    """

    with create_graph_from_db(
        arrow_client,
        query_runner,
        "g",
        graph_data,
        "MATCH (n) WITH gds.graph.project.remote(n, null, {sourceNodeLabels: labels(n), targetNodeLabels: null, sourceNodeProperties: properties(n)}) as g RETURN g",
    ) as G:
        yield G


@pytest.fixture
def node_properties_endpoints(
    arrow_client: AuthenticatedArrowClient,
) -> Generator[NodePropertiesArrowEndpoints, None, None]:
    yield NodePropertiesArrowEndpoints(arrow_client)


@pytest.fixture
def node_properties_endpoints_with_db(
    arrow_client: AuthenticatedArrowClient, query_runner: QueryRunner
) -> Generator[NodePropertiesArrowEndpoints, None, None]:
    yield NodePropertiesArrowEndpoints(arrow_client, query_runner)


def test_stream_node_properties(node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph) -> None:
    result = node_properties_endpoints.stream(G=sample_graph, node_properties=["prop1", "prop2"])

    assert len(result) == 3
    assert "nodeId" in result.columns
    assert "prop1" in result.columns
    assert "prop2" in result.columns
    assert set(result["prop1"].tolist()) == {1, 2, 3}
    assert set(result["prop2"].tolist()) == {42.0, 43.0, 44.0}


@pytest.mark.db_integration
def test_stream_node_properties_with_db_properties(
    node_properties_endpoints_with_db: NodePropertiesArrowEndpoints, db_graph: Graph
) -> None:
    result = node_properties_endpoints_with_db.stream(
        G=db_graph, node_properties=["prop1"], db_node_properties=["prop2"]
    )

    assert len(result) == 3
    assert "nodeId" in result.columns
    assert "prop1" in result.columns
    assert "prop2" in result.columns
    assert set(result["prop1"].tolist()) == {1, 2, 3}
    assert set(result["prop2"].tolist()) == {42.0, 43.0, 44.0}


def test_stream_node_properties_with_labels(
    node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph
) -> None:
    result = node_properties_endpoints.stream(G=sample_graph, node_properties=["prop1"], list_node_labels=True)

    assert len(result) == 3
    assert "nodeId" in result.columns
    assert "prop1" in result.columns
    assert "nodeLabels" in result.columns
    assert set(result["prop1"].tolist()) == {1, 2, 3}


def test_stream_single_node_property(
    node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph
) -> None:
    result = NodePropertyEndpoints(node_properties_endpoints).stream(G=sample_graph, node_property="prop1")

    assert len(result) == 3
    assert set(result.columns) == {"nodeId", "propertyValue"}
    assert set(result["propertyValue"].tolist()) == {1, 2, 3}


def test_stream_single_node_property_with_labels(
    node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph
) -> None:
    result = NodePropertyEndpoints(node_properties_endpoints).stream(
        G=sample_graph, node_property="prop1", list_node_labels=True
    )

    assert len(result) == 3
    assert set(result.columns) == {"nodeId", "nodeLabels", "propertyValue"}
    assert set(result["propertyValue"].tolist()) == {1, 2, 3}


def test_get_node_properties(node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph) -> None:
    result = node_properties_endpoints.get(G=sample_graph, node_properties=["prop1", "prop2"], node_ids=[0, 2])

    assert result == {0: {"prop1": 1, "prop2": 42.0}, 2: {"prop1": 3, "prop2": 44.0}}


def test_get_node_properties_filtered_by_node_label(
    node_properties_endpoints: NodePropertiesArrowEndpoints, arrow_client: AuthenticatedArrowClient
) -> None:
    gdl = """
        CREATE
        (a: Node {prop1: 1}),
        (b: Other {prop1: 2})
    """

    with create_graph(arrow_client, "get_node_properties_by_label", gdl) as G:
        node_properties = node_properties_endpoints.get(
            G=G, node_properties=["prop1"], node_ids=[0, 1], node_label="Node"
        )
        assert node_properties == {0: {"prop1": 1}}

        other_properties = node_properties_endpoints.get(
            G=G, node_properties=["prop1"], node_ids=[0, 1], node_label="Other"
        )
        assert other_properties == {1: {"prop1": 2}}


@pytest.mark.db_integration
def test_stream_single_node_property_with_db_properties(
    node_properties_endpoints_with_db: NodePropertiesArrowEndpoints, db_graph: Graph
) -> None:
    result = NodePropertyEndpoints(node_properties_endpoints_with_db).stream(
        G=db_graph, node_property="prop1", db_node_properties=["prop2"]
    )

    assert len(result) == 3
    assert set(result.columns) == {"nodeId", "propertyValue", "prop2"}
    assert set(result["propertyValue"].tolist()) == {1, 2, 3}
    assert set(result["prop2"].tolist()) == {42.0, 43.0, 44.0}


@pytest.mark.db_integration
def test_write_node_properties(
    node_properties_endpoints_with_db: NodePropertiesArrowEndpoints, db_graph: Graph, query_runner: QueryRunner
) -> None:
    result = node_properties_endpoints_with_db.write(G=db_graph, node_properties=["prop1", "prop2"])

    assert result.graph_name == db_graph.name()
    assert result.node_properties == ["prop1", "prop2"]
    assert result.write_millis >= 0
    assert result.properties_written == 6  # 3 nodes * 2 properties

    # Verify properties were written to database
    props_written = query_runner.run_cypher(
        """
        MATCH (n:Node)
        WHERE n.prop1 IS NOT NULL AND n.prop2 IS NOT NULL
        RETURN COUNT(n) as written
    """,
        query_type=QueryType.USER_ACTION,
    ).squeeze()

    assert props_written == 3


def test_drop_node_properties(node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph) -> None:
    # Drop one property
    drop_result = node_properties_endpoints.drop(G=sample_graph, node_properties=["prop1"])

    assert drop_result.graph_name == sample_graph.name()
    assert drop_result.node_properties == ["prop1"]
    assert drop_result.properties_removed == 3  # 3 nodes * 1 property


def test_drop_multiple_node_properties(
    node_properties_endpoints: NodePropertiesArrowEndpoints, sample_graph: Graph
) -> None:
    # Drop both properties
    drop_result = node_properties_endpoints.drop(G=sample_graph, node_properties=["prop1", "prop2"])

    assert drop_result.graph_name == sample_graph.name()
    assert drop_result.node_properties == ["prop1", "prop2"]
    assert drop_result.properties_removed == 6  # 3 nodes * 2 properties
