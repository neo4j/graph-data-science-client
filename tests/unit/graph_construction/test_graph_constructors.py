from unittest import mock

import pytest
from pandas import DataFrame

from graphdatascience.graph_construction.arrow_v1_graph_constructor import ArrowV1GraphConstructor
from graphdatascience.graph_construction.arrow_v2_triplet_graph_constructor import to_triplet_dataframe
from graphdatascience.graph_construction.cypher_graph_constructor import CypherGraphConstructor
from graphdatascience.versions import ServerVersion
from tests.unit.conftest import CollectingQueryRunner


def test_arrow_v1_constructor_forwards_inverse_indexed_relationship_types() -> None:
    client = mock.Mock()
    constructor = ArrowV1GraphConstructor(
        database="db",
        graph_name="g",
        flight_client=client,
        inverse_indexed_relationship_types=["KNOWS"],
    )

    constructor.run([DataFrame({"sourceNodeId": [0]})], [DataFrame({"sourceNodeId": [0], "targetNodeId": [1]})])

    client.create_graph.assert_called_once()
    _, kwargs = client.create_graph.call_args
    assert kwargs["inverse_indexed_relationship_types"] == ["KNOWS"]


def test_cypher_constructor_forwards_inverse_indexed_relationship_types() -> None:
    runner = CollectingQueryRunner(
        ServerVersion(3, 0, 0),
        result_mock={"sysInfo": DataFrame({"value": ["Community"]})},
    )

    constructor = CypherGraphConstructor(
        query_runner=runner,
        graph_name="g",
        inverse_indexed_relationship_types=["KNOWS"],
    )

    with mock.patch.object(CypherGraphConstructor.CypherProjectionRunner, "run", autospec=True) as mock_run:
        constructor.run(
            [DataFrame({"sourceNodeId": [0], "Person": [1]})],
            [DataFrame({"sourceNodeId": [0], "targetNodeId": [1], "KNOWS": [1]})],
        )

    mock_run.assert_called_once()
    runner_instance = mock_run.call_args[0][0]
    assert runner_instance._inverse_indexed_relationship_types == ["KNOWS"]


def test_to_triplet_dataframe_renames_node_ids_and_prefixes_properties() -> None:
    df = DataFrame(
        {
            "sourceNodeId": [0],
            "targetNodeId": [1],
            "relationshipType": ["REL"],
            "weight": [0.5],
            "sourceNodeLabels": ["A"],
            "targetNodeLabels": ["B"],
            "sourceNode.age": [42],
            "targetNode.age": [43],
        }
    )

    triplet = to_triplet_dataframe(df)

    assert list(triplet.columns) == [
        "sourceNode",
        "targetNode",
        "relationshipType",
        "relationship.weight",
        "sourceNodeLabels",
        "targetNodeLabels",
        "sourceNode.age",
        "targetNode.age",
    ]
    assert triplet["sourceNode"].tolist() == [0]
    assert triplet["relationship.weight"].tolist() == [0.5]


def test_to_triplet_dataframe_passes_triplet_native_columns_through() -> None:
    df = DataFrame({"sourceNode": [0], "targetNode": [1], "relationship.weight": [0.5]})

    assert to_triplet_dataframe(df).equals(df)


def test_to_triplet_dataframe_rejects_duplicate_id_columns() -> None:
    df = DataFrame({"sourceNodeId": [0], "sourceNode": [0], "targetNodeId": [1]})

    with pytest.raises(ValueError, match="has both 'sourceNodeId' and 'sourceNode' columns"):
        to_triplet_dataframe(df)
