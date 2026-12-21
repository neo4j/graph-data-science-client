from unittest.mock import Mock

from pytest_mock import MockerFixture

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.arrow.catalog.node_properties_arrow_endpoints import (
    NodePropertiesArrowEndpoints,
)
from tests.unit.arrow_client.arrow_test_utils import ArrowTestResult


def test_get_returns_properties_by_node_id(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    arrow_client.do_action_with_retry.return_value = [
        ArrowTestResult({"0": {"prop1": 1, "prop2": 42.0}, "2": {"prop1": 3, "prop2": 44.0}})
    ]
    endpoints = NodePropertiesArrowEndpoints(arrow_client)
    G = Mock(spec=Graph)
    G.name.return_value = "g"

    result = endpoints.get(G, ["prop1", "prop2"], [0, 2], node_label="Node")

    assert result == {0: {"prop1": 1, "prop2": 42.0}, 2: {"prop1": 3, "prop2": 44.0}}
    arrow_client.do_action_with_retry.assert_called_once_with(
        "v2/graph.nodeProperties.get",
        {"graphName": "g", "nodeProperties": ["prop1", "prop2"], "nodeIds": [0, 2], "nodeLabel": "Node"},
    )


def test_get_returns_empty_mapping_for_no_matches(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    arrow_client.do_action_with_retry.return_value = [ArrowTestResult({})]
    endpoints = NodePropertiesArrowEndpoints(arrow_client)
    G = Mock(spec=Graph)
    G.name.return_value = "g"

    assert endpoints.get(G, ["prop1"], [0], node_label="Other") == {}
