from typing import Any
from unittest import mock

from graphdatascience.arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from graphdatascience.procedure_surface.arrow.catalog.scale_properties_arrow_endpoints import (
    ScalePropertiesArrowEndpoints,
)
from graphdatascience.session import AuraGraphDataScience
from graphdatascience.session.session_lifecycle_manager import Noop


def _graph() -> mock.Mock:
    G = mock.Mock()
    G.name.return_value = "g"
    return G


def test_session_exposes_top_level_scale_properties() -> None:
    endpoints = AuraGraphDataScience(
        mock.Mock(spec=AuthenticatedArrowClient),
        db_query_runner=None,
        session_lifecycle_manager=Noop(),
        show_progress=False,
    )

    assert isinstance(endpoints.scale_properties, ScalePropertiesArrowEndpoints)


def test_compute_starts_a_job_without_materializing_the_result() -> None:
    endpoints = ScalePropertiesArrowEndpoints(
        arrow_client=mock.Mock(spec=AuthenticatedArrowClient), write_protocol=None
    )

    with mock.patch(
        "graphdatascience.procedure_surface.arrow.endpoints_helper_base.JobClient.run_job",
        return_value="job-123",
    ) as run_job:
        handle = endpoints.compute(
            G=_graph(),
            node_properties=["age"],
            scaler={"type": "Log", "offset": 1.0},
            node_labels=["Person"],
            username="alice",
        )

    assert handle.job_id() == "job-123"

    endpoint, config = run_job.call_args.args[1], run_job.call_args.args[2]
    assert endpoint == "v2/graph.nodeProperties.scale"
    assert config == {
        "graphName": "g",
        "nodeProperties": ["age"],
        "scaler": {"type": "Log", "offset": 1.0},
        "nodeLabels": ["Person"],
        "username": "alice",
        "logProgress": True,
        "sudo": False,
    }


def test_compute_sends_the_scaler_configuration() -> None:
    endpoints = ScalePropertiesArrowEndpoints(
        arrow_client=mock.Mock(spec=AuthenticatedArrowClient), write_protocol=None
    )

    with mock.patch(
        "graphdatascience.procedure_surface.arrow.endpoints_helper_base.JobClient.run_job",
        return_value="job-123",
    ) as run_job:
        endpoints.compute(G=_graph(), node_properties=["age"], scaler="Mean")

    config: dict[str, Any] = run_job.call_args.args[2]
    assert config["scaler"] == "Mean"
