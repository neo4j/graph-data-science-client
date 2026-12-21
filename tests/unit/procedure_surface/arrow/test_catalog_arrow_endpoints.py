from contextlib import ExitStack
from unittest import mock

import pytest
from pandas import DataFrame
from pytest_mock import MockerFixture

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.arrow_client.v2.api_types import JobStatus
from graphdatascience.graph.graph_api import Graph
from graphdatascience.procedure_surface.arrow.catalog.catalog_arrow_endpoints import CatalogArrowEndpoints
from graphdatascience.session.graph_mapping_context import GraphMappingContext
from tests.unit.arrow_client.arrow_test_utils import ArrowTestResult

CATALOG_MODULE = "graphdatascience.procedure_surface.arrow.catalog.catalog_arrow_endpoints"


def test_construct_with_no_rels(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    job_id = "job-123"

    relationship_loading_done_status = JobStatus(
        jobId=job_id,
        status="RELATIONSHIP_LOADING",
        progress=-1,
        description="",
    )
    construct_done_status = JobStatus(
        jobId=job_id,
        status="Done",
        progress=-1,
        description="",
    )

    do_action_with_retry = mocker.Mock()
    do_action_with_retry.side_effect = [
        iter([ArrowTestResult(relationship_loading_done_status.dump_camel())]),
        iter([ArrowTestResult(construct_done_status.dump_camel())]),
    ]

    arrow_client.do_action_with_retry = do_action_with_retry

    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)

    nodes = DataFrame(
        {
            "nodeId": [0, 1],
            "labels": [["A"], ["B"]],
            "propA": [1337, 42.1],
        }
    )
    with patch_gds_arrow_client(job_id):
        G = endpoints.construct(graph_name="g", nodes=nodes, relationships=[])
        assert G.name() == "g"


def test_construct_with_df_lists(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    job_id = "foo"
    relationship_loading_done_status = JobStatus(
        jobId=job_id,
        status="RELATIONSHIP_LOADING",
        progress=-1,
        description="",
    )
    construct_done_status = JobStatus(
        jobId=job_id,
        status="Done",
        progress=-1,
        description="",
    )

    do_action_with_retry = mocker.Mock()
    do_action_with_retry.side_effect = [
        iter([ArrowTestResult(relationship_loading_done_status.dump_camel())]),
        iter([ArrowTestResult(construct_done_status.dump_camel())]),
    ]
    arrow_client.do_action_with_retry = do_action_with_retry

    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)

    nodes = [
        DataFrame({"nodeId": [0, 1], "labels": ["a", "a"], "property": [6.0, 7.0]}),
        DataFrame({"nodeId": [2, 3], "labels": ["b", "b"], "q": [-500, -400]}),
    ]
    relationships = [
        DataFrame(
            {"sourceNodeId": [0, 1], "targetNodeId": [1, 2], "relationshipType": ["A", "A"], "weights": [0.2, 0.3]}
        ),
        DataFrame({"sourceNodeId": [2, 3], "targetNodeId": [3, 0], "relationshipType": ["B", "B"]}),
    ]
    with patch_gds_arrow_client(job_id):
        G = endpoints.construct(graph_name="g", nodes=nodes, relationships=relationships)
        assert G.name() == "g"


def test_node_properties_endpoint_inherits_show_progress(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)

    quiet_endpoints = CatalogArrowEndpoints(arrow_client=arrow_client, show_progress=False)
    loud_endpoints = CatalogArrowEndpoints(arrow_client=arrow_client, show_progress=True)

    # `.node_properties` is typed as the abstract endpoint; the concrete arrow impl carries _show_progress.
    assert getattr(quiet_endpoints.node_properties, "_show_progress") is False
    assert getattr(loud_endpoints.node_properties, "_show_progress") is True


def _triplet_endpoints(mocker: MockerFixture, job_id: str) -> CatalogArrowEndpoints:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)

    construct_done_status = JobStatus(jobId=job_id, status="Done", progress=-1, description="")

    do_action_with_retry = mocker.Mock()
    do_action_with_retry.side_effect = [iter([ArrowTestResult(construct_done_status.dump_camel())])]
    arrow_client.do_action_with_retry = do_action_with_retry

    return CatalogArrowEndpoints(arrow_client=arrow_client)


def _patch_triplet_arrow_client(
    mocker: MockerFixture, job_id: str
) -> tuple[mock.MagicMock, mock.MagicMock, mock.MagicMock]:
    create = mocker.patch(
        "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.create_graph_from_triplets",
        return_value=job_id,
    )
    upload = mocker.patch(
        "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.upload_triplets",
        return_value=None,
    )
    done = mocker.patch(
        "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.triplet_load_done",
        return_value=None,
    )
    return create, upload, done


def test_construct_from_relationships_only(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    create, upload, done = _patch_triplet_arrow_client(mocker, "job-123")
    create_tables = mocker.patch(
        "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.create_graph",
        return_value="job-123",
    )

    relationships = DataFrame(
        {
            "sourceNodeId": [0, 1],
            "targetNodeId": [1, 2],
            "relationshipType": ["REL", "REL"],
            "weight": [0.2, 0.3],
        }
    )

    G = endpoints.construct(graph_name="g", relationships=relationships)

    assert G.name() == "g"
    create_tables.assert_not_called()
    create.assert_called_once_with(
        graph_name="g",
        undirected_relationship_types=[],
        inverse_indexed_relationship_types=[],
        concurrency=None,
    )
    upload.assert_called_once()
    assert upload.call_args.args[0] == "job-123"
    uploaded = upload.call_args.args[1]
    assert len(uploaded) == 1
    assert list(uploaded[0].columns) == ["sourceNode", "targetNode", "relationshipType", "relationship.weight"]
    assert uploaded[0]["sourceNode"].tolist() == [0, 1]
    assert uploaded[0]["relationship.weight"].tolist() == [0.2, 0.3]
    done.assert_called_once_with("job-123")


def test_construct_from_relationships_only_passes_triplet_columns_through(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    _, upload, _ = _patch_triplet_arrow_client(mocker, "job-123")

    relationships = DataFrame(
        {
            "sourceNodeId": [0],
            "targetNodeId": [1],
            "relationshipType": ["REL"],
            "sourceNodeLabels": [["A"]],
            "targetNodeLabels": [["B"]],
            "sourceNode.age": [42],
            "targetNode.age": [43],
        }
    )

    endpoints.construct(graph_name="g", relationships=relationships)

    uploaded = upload.call_args.args[1][0]
    assert list(uploaded.columns) == [
        "sourceNode",
        "targetNode",
        "relationshipType",
        "sourceNodeLabels",
        "targetNodeLabels",
        "sourceNode.age",
        "targetNode.age",
    ]


def test_construct_from_relationships_only_forwards_options(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    create, _, _ = _patch_triplet_arrow_client(mocker, "job-123")
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")

    endpoints.construct(
        graph_name="g",
        nodes=[],
        relationships=DataFrame({"sourceNodeId": [0], "targetNodeId": [1]}),
        concurrency=4,
        undirected_relationship_types=["REL"],
        inverse_indexed_relationship_types=["REV"],
        overwrite=True,
    )

    drop_spy.assert_called_once_with("g", fail_if_missing=False)
    create.assert_called_once_with(
        graph_name="g",
        undirected_relationship_types=["REL"],
        inverse_indexed_relationship_types=["REV"],
        concurrency=4,
    )


def test_construct_from_relationships_only_rejects_duplicate_id_columns(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    create, upload, done = _patch_triplet_arrow_client(mocker, "job-123")

    relationships = DataFrame({"sourceNodeId": [0], "sourceNode": [0], "targetNodeId": [1]})

    with pytest.raises(ValueError, match="has both 'sourceNodeId' and 'sourceNode' columns"):
        endpoints.construct(graph_name="g", relationships=relationships)

    create.assert_not_called()
    upload.assert_not_called()
    done.assert_not_called()


def test_construct_requires_nodes_or_relationships(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")

    with pytest.raises(ValueError, match="requires node dataframes, relationship dataframes, or both"):
        endpoints.construct(graph_name="g", overwrite=True)

    drop_spy.assert_not_called()


def test_construct_from_relationships_only_registers_graph_mapping(mocker: MockerFixture) -> None:
    endpoints = _triplet_endpoints(mocker, "job-123")
    _patch_triplet_arrow_client(mocker, "job-123")
    endpoints._graph_mapping_context = mocker.Mock(spec=GraphMappingContext)
    register_spy = mocker.patch.object(endpoints._graph_mapping_context, "register")

    endpoints.construct(
        graph_name="g",
        relationships=DataFrame({"sourceNodeId": [0], "targetNodeId": [1]}),
    )

    register_spy.assert_called_once_with("g")


def patch_gds_arrow_client(create_graph_job_id: str) -> ExitStack:
    exit_stack = ExitStack()
    patches = [
        mock.patch(
            "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.create_graph",
            return_value=create_graph_job_id,
        ),
        mock.patch(
            "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.upload_nodes",
            return_value=None,
        ),
        mock.patch(
            "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.upload_relationships",
            return_value=None,
        ),
        mock.patch(
            "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.node_load_done",
            return_value=None,
        ),
        mock.patch(
            "graphdatascience.arrow_client.v2.gds_arrow_client.GdsArrowClient.relationship_load_done",
            return_value=None,
        ),
    ]

    for p in patches:
        exit_stack.enter_context(p)

    return exit_stack


def _generate_summary() -> dict[str, object]:
    return {
        "name": "g",
        "nodes": 4,
        "relationships": 5,
        "generateMillis": 42,
        "relationshipSeed": 123,
        "averageDegree": 2.5,
        "relationshipDistribution": "UNIFORM",
        "relationshipProperty": None,
    }


def _filter_summary() -> dict[str, object]:
    return {
        "graphName": "filtered",
        "fromGraphName": "g",
        "nodeFilter": "true",
        "relationshipFilter": "true",
        "nodeCount": 2,
        "relationshipCount": 1,
        "projectMillis": 7,
    }


def _construct_nodes() -> DataFrame:
    return DataFrame({"nodeId": [0, 1], "labels": [["A"], ["B"]]})


def _construct_endpoints(mocker: MockerFixture, job_id: str) -> CatalogArrowEndpoints:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)

    relationship_loading_done_status = JobStatus(
        jobId=job_id, status="RELATIONSHIP_LOADING", progress=-1, description=""
    )
    construct_done_status = JobStatus(jobId=job_id, status="Done", progress=-1, description="")

    do_action_with_retry = mocker.Mock()
    do_action_with_retry.side_effect = [
        iter([ArrowTestResult(relationship_loading_done_status.dump_camel())]),
        iter([ArrowTestResult(construct_done_status.dump_camel())]),
    ]
    arrow_client.do_action_with_retry = do_action_with_retry

    return CatalogArrowEndpoints(arrow_client=arrow_client)


def test_construct_forwards_inverse_indexed_relationship_types(mocker: MockerFixture) -> None:
    endpoints = _construct_endpoints(mocker, "job-123")

    with patch_gds_arrow_client("job-123"):
        endpoints.construct(
            graph_name="g",
            nodes=_construct_nodes(),
            relationships=[],
            inverse_indexed_relationship_types=["REL"],
        )


def test_construct_overwrite_drops_existing_graph(mocker: MockerFixture) -> None:
    endpoints = _construct_endpoints(mocker, "job-123")
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")

    with patch_gds_arrow_client("job-123"):
        G = endpoints.construct(graph_name="g", nodes=_construct_nodes(), relationships=[], overwrite=True)

    drop_spy.assert_called_once_with("g", fail_if_missing=False)
    assert G.name() == "g"


def test_construct_does_not_drop_by_default(mocker: MockerFixture) -> None:
    endpoints = _construct_endpoints(mocker, "job-123")
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")

    with patch_gds_arrow_client("job-123"):
        endpoints.construct(graph_name="g", nodes=_construct_nodes(), relationships=[])

    drop_spy.assert_not_called()


def test_generate_overwrite_drops_existing_graph(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_generate_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    endpoints.generate("g", 4, 2.5, overwrite=True)

    drop_spy.assert_called_once_with("g", fail_if_missing=False)


def test_generate_does_not_drop_by_default(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_generate_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    endpoints.generate("g", 4, 2.5)

    drop_spy.assert_not_called()


def test_generate_async_overwrite_drops_existing_graph(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job", return_value="job-1")

    endpoints.generate_async("g", 4, 2.5, overwrite=True)

    drop_spy.assert_called_once_with("g", fail_if_missing=False)


def test_filter_overwrite_drops_existing_graph(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_filter_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    G = Graph("g", mocker.Mock())

    endpoints.filter(G, "filtered", "true", "true", overwrite=True)

    drop_spy.assert_called_once_with("filtered", fail_if_missing=False)


def test_filter_does_not_drop_by_default(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_filter_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    G = Graph("g", mocker.Mock())

    endpoints.filter(G, "filtered", "true", "true")

    drop_spy.assert_not_called()


def test_filter_async_overwrite_drops_existing_graph(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job", return_value="job-1")

    G = Graph("g", mocker.Mock())

    endpoints.filter_async(G, "filtered", "true", "true", overwrite=True)

    drop_spy.assert_called_once_with("filtered", fail_if_missing=False)


def test_filter_rejects_name_equal_to_source_graph(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    drop_spy = mocker.patch.object(endpoints._graph_ops, "drop")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_filter_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    G = Graph("g", mocker.Mock())

    with pytest.raises(ValueError, match="must not equal the source graph name"):
        endpoints.filter(G, "g", "true", "true", overwrite=True)

    drop_spy.assert_not_called()


def test_construct_registers_graph_mapping(mocker: MockerFixture) -> None:
    endpoints = _construct_endpoints(mocker, "job_123")
    endpoints._graph_mapping_context = mocker.Mock(spec=GraphMappingContext)
    register_spy = mocker.patch.object(endpoints._graph_mapping_context, "register")

    with patch_gds_arrow_client("job_123"):
        endpoints.construct(graph_name="g", nodes=_construct_nodes(), relationships=[])

    register_spy.assert_called_once_with("g")


def test_generate_registers_graph_mapping(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    graph_mapping_context = mocker.Mock(spec=GraphMappingContext)
    endpoints._graph_mapping_context = graph_mapping_context
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_generate_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    endpoints.generate("g", 4, 2.5)

    graph_mapping_context.register.assert_called_once_with("g")


def test_filter_registers_graph_mapping(mocker: MockerFixture) -> None:
    arrow_client = mocker.Mock(spec=AuthenticatedArrowClient)
    endpoints = CatalogArrowEndpoints(arrow_client=arrow_client)
    graph_mapping_context = mocker.Mock(spec=GraphMappingContext)
    endpoints._graph_mapping_context = graph_mapping_context
    mocker.patch(f"{CATALOG_MODULE}.JobClient.run_job_and_wait", return_value="job-1")
    mocker.patch(f"{CATALOG_MODULE}.JobClient.get_summary", return_value=_filter_summary())
    mocker.patch(f"{CATALOG_MODULE}.get_graph", return_value=mocker.Mock())

    G = Graph("g", mocker.Mock())

    endpoints.filter(G, "filtered", "true", "true")

    graph_mapping_context.register.assert_called_once_with("filtered")
