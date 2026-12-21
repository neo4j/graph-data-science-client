from unittest import mock
from unittest.mock import Mock

import pandas as pd
import pytest

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.error.standalone_session_error import NotAvailableInStandaloneSessions
from graphdatascience.procedure_surface.arrow.util_arrow_endpoints import UtilArrowEndpoints
from graphdatascience.query_runner.query_mode import QueryMode
from tests.unit.arrow_client.arrow_test_utils import ArrowTestResult
from tests.unit.conftest import DEFAULT_SERVER_VERSION, CollectingQueryRunner


def _runner() -> CollectingQueryRunner:
    return CollectingQueryRunner(DEFAULT_SERVER_VERSION)


def _arrow_client() -> Mock:
    return Mock(spec=AuthenticatedArrowClient)


def test_as_node_runs_db_cypher() -> None:
    query_runner = _runner()
    query_runner.add__mock_result("MATCH (n) WHERE id(n) = $nodeId", pd.DataFrame({"n": ["node-1"]}))
    util = UtilArrowEndpoints(_arrow_client(), query_runner)

    assert util.as_node(1) == "node-1"
    assert query_runner.last_query() == "MATCH (n) WHERE id(n) = $nodeId RETURN n"
    assert query_runner.last_params() == {"nodeId": 1}
    run_args = query_runner.last_run_args()
    assert run_args["mode"] == QueryMode.READ
    assert run_args["retryable"] is True


def test_as_nodes_runs_db_cypher() -> None:
    query_runner = _runner()
    query_runner.add__mock_result("MATCH (n) WHERE id(n) IN $nodeIds", pd.DataFrame({"nodes": [["node-1", "node-2"]]}))
    util = UtilArrowEndpoints(_arrow_client(), query_runner)

    assert util.as_nodes([1, 2]) == ["node-1", "node-2"]
    assert query_runner.last_query() == "MATCH (n) WHERE id(n) IN $nodeIds RETURN collect(n)"
    assert query_runner.last_params() == {"nodeIds": [1, 2]}


def test_one_hot_encoding_is_client_side() -> None:
    query_runner = _runner()
    util = UtilArrowEndpoints(_arrow_client(), query_runner)

    assert util.one_hot_encoding(["a", "b", "c"], ["b"]) == [0, 1, 0]
    # Computed client-side: no query is issued against the database.
    assert query_runner.queries == []


def test_one_hot_encoding_works_without_database() -> None:
    # Standalone session (no DB) is fine: one_hot_encoding does not touch the database.
    util = UtilArrowEndpoints(_arrow_client(), None)

    assert util.one_hot_encoding(["a", "b", "c"], ["a", "c"]) == [1, 0, 1]


def test_node_property_uses_node_properties_get_action() -> None:
    arrow_client = _arrow_client()
    arrow_client.do_action_with_retry.return_value = [ArrowTestResult({"1": {"rank": 0.42}})]
    util = UtilArrowEndpoints(arrow_client, _runner())
    graph = mock.Mock()
    graph.name.return_value = "g"

    assert util.node_property(graph, 1, "rank", node_label="City") == 0.42
    arrow_client.do_action_with_retry.assert_called_once_with(
        "v2/graph.nodeProperties.get",
        {"graphName": "g", "nodeProperties": ["rank"], "nodeIds": [1], "nodeLabel": "City"},
    )


def test_node_property_returns_none_if_node_does_not_match_label() -> None:
    arrow_client = _arrow_client()
    arrow_client.do_action_with_retry.return_value = [ArrowTestResult({})]
    util = UtilArrowEndpoints(arrow_client, _runner())
    graph = mock.Mock()
    graph.name.return_value = "g"

    assert util.node_property(graph, 1, "rank", node_label="Other") is None


def test_find_node_id_runs_db_cypher() -> None:
    query_runner = _runner()
    query_runner.add__mock_result("RETURN id(n) AS id", pd.DataFrame({"id": [42]}))
    util = UtilArrowEndpoints(_arrow_client(), query_runner)

    assert util.find_node_id(["City"], {"name": "New York City"}) == 42
    assert query_runner.last_query() == "MATCH (n:`City` {`name`: $value_0}) RETURN id(n) AS id"
    assert query_runner.last_params() == {"value_0": "New York City"}
    assert query_runner.last_run_args()["mode"] == QueryMode.READ


def test_standalone_session_raises() -> None:
    util = UtilArrowEndpoints(_arrow_client(), None)

    with pytest.raises(NotAvailableInStandaloneSessions):
        util.as_node(1)
    with pytest.raises(NotAvailableInStandaloneSessions):
        util.as_nodes([1])
    with pytest.raises(NotAvailableInStandaloneSessions):
        util.find_node_id(["City"])
