from io import StringIO
from typing import Any
from unittest.mock import Mock

import pytest
from pyarrow import ArrowKeyError
from pyarrow.flight import FlightTimedOutError
from pytest_mock import MockerFixture

from graphdatascience.arrow_client.v2.api_types import UNKNOWN_PROGRESS, JobIdConfig, JobStatus
from graphdatascience.arrow_client.v2.job_client import JobClient
from graphdatascience.query_runner.termination_flag import TerminationFlag
from tests.unit.arrow_client.arrow_test_utils import ArrowTestResult


def stub_action_responses(mocker: MockerFixture, mock_client: Mock, responses: list[Any]) -> None:
    """Queue one response per polling call, which uses ``do_action_with_retry``.

    Each entry is either a ``JobStatus``/dict poll result or an exception instance to raise.
    """
    mock_client.do_action_with_retry = mocker.Mock(
        side_effect=[r if isinstance(r, BaseException) else iter([ArrowTestResult(_dump(r))]) for r in responses]
    )


def stub_submission_responses(mock_client: Mock, responses: list[Any]) -> None:
    """Queue one response per job submission, which uses ``do_action``.

    Each entry is either a job id dict or an exception instance to raise.
    """
    mock_client.do_action = Mock(
        side_effect=[r if isinstance(r, BaseException) else iter([ArrowTestResult(_dump(r))]) for r in responses]
    )


def _dump(response: JobStatus | dict[str, Any]) -> dict[str, Any]:
    return response.dump_camel() if isinstance(response, JobStatus) else response


def test_run_job(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-123"
    endpoint = "v2/test.endpoint"
    config = {"param1": "value1", "param2": 42}

    stub_submission_responses(mock_client, [{"jobId": job_id}])

    result = JobClient.run_job(mock_client, endpoint, config)

    mock_client.do_action.assert_called_once_with(endpoint, config)
    assert result == job_id


def test_run_job_and_wait(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-456"
    endpoint = "v2/test.endpoint"
    config = {"param": "value"}

    job_id_config = JobIdConfig(jobId=job_id)
    status = JobStatus(jobId=job_id, progress=1.0, status="Done", description="")

    stub_submission_responses(mock_client, [job_id_config.dump_camel()])
    stub_action_responses(mocker, mock_client, [status])

    result = JobClient().run_job_and_wait(mock_client, endpoint, config, show_progress=False)

    mock_client.do_action_with_retry.assert_called_with("v2/jobs.status", job_id_config.dump_camel())
    assert result == job_id


def test_wait_for_job_completes_immediately(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-789"

    status = JobStatus(jobId=job_id, progress=1.0, status="Done", description="")

    stub_action_responses(mocker, mock_client, [status])

    JobClient().wait_for_job(mock_client, job_id, show_progress=False)

    mock_client.do_action_with_retry.assert_called_once_with("v2/jobs.status", JobIdConfig(jobId=job_id).dump_camel())


def test_wait_for_job_waits_for_completion(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-waiting"
    status_running = JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="")
    status_done = JobStatus(jobId=job_id, progress=1.0, status="Done", description="")

    stub_action_responses(mocker, mock_client, [status_running, status_done])

    JobClient().wait_for_job(mock_client, job_id, show_progress=False)

    assert mock_client.do_action_with_retry.call_count == 2


def test_wait_for_job_waits_for_expected_status(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-waiting"
    status_running = JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="")
    status_done = JobStatus(jobId=job_id, progress=1.0, status="RELATIONSHIP_LOADING", description="")

    stub_action_responses(mocker, mock_client, [status_running, status_done])

    JobClient().wait_for_job(mock_client, job_id, show_progress=False, expected_status="RELATIONSHIP_LOADING")

    assert mock_client.do_action_with_retry.call_count == 2


def test_wait_for_job_waits_for_aborted(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-waiting"
    status_running = JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="")
    status_done = JobStatus(jobId=job_id, progress=1.0, status="Aborted", description="")

    stub_action_responses(mocker, mock_client, [status_running, status_done])

    JobClient().wait_for_job(mock_client, job_id, show_progress=False)

    assert mock_client.do_action_with_retry.call_count == 2


def test_wait_for_job_stops_on_interrupt(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-waiting"
    stub_action_responses(mocker, mock_client, [])

    termination_flag = TerminationFlag.create()
    termination_flag.set()

    with pytest.raises(
        RuntimeError, match="Closing client connection. Note, the query will be continued on the server-side"
    ):
        JobClient().wait_for_job(mock_client, job_id, show_progress=False, termination_flag=termination_flag)

    assert mock_client.do_action_with_retry.call_count == 0


def test_wait_for_job_progress_bar_quantive(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-progress"
    status_running = JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="Algo :: Halfway there")
    status_done = JobStatus(jobId=job_id, progress=1.0, status="Done", description="Algo")

    stub_action_responses(mocker, mock_client, [status_running, status_done])

    with StringIO() as pbarOutputStream:
        client = JobClient(progress_bar_options={"file": pbarOutputStream, "mininterval": 0, "ascii": True})
        client.wait_for_job(mock_client, job_id, show_progress=True)

        progress_output = pbarOutputStream.getvalue().split("\r")
        assert "Algo:  50%|#####     | 50.0/100 [00:00<?, ?%/s]" in progress_output
        assert any("Algo: 100%|##########| 100.0/100" in line for line in progress_output)


def test_wait_for_job_progress_bar_qualitative(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-progress"
    status_initial = JobStatus(jobId=job_id, progress=UNKNOWN_PROGRESS, status="RUNNING", description="Algo")
    status_running = JobStatus(
        jobId=job_id, progress=UNKNOWN_PROGRESS, status="RUNNING", description="Algo :: Halfway there"
    )
    status_done = JobStatus(jobId=job_id, progress=UNKNOWN_PROGRESS, status="Done", description="Algo")

    stub_action_responses(mocker, mock_client, [status_initial, status_running, status_done])

    with StringIO() as pbarOutputStream:
        client = JobClient(progress_bar_options={"file": pbarOutputStream, "mininterval": 0})
        client.wait_for_job(mock_client, job_id, show_progress=True)

        progress_output = pbarOutputStream.getvalue().split("\r")
        assert "Algo [elapsed: 00:00 ]" in progress_output
        assert "Algo [elapsed: 00:00 , status: RUNNING, task: Halfway there]" in progress_output
        assert any("Algo [elapsed: 00:00 , status: FINISHED]" in line for line in progress_output)


def test_wait_for_job_uses_single_bar(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-single-bar"
    statuses = [
        JobStatus(jobId=job_id, progress=0.25, status="RUNNING", description="GS :: Training epoch 1"),
        JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="GS :: Training epoch 2"),
        JobStatus(jobId=job_id, progress=1.0, status="Done", description="GS"),
    ]

    stub_action_responses(mocker, mock_client, statuses)

    bar_cls = mocker.patch("graphdatascience.arrow_client.v2.job_client.TqdmProgressBar")
    bars = [mocker.Mock()]
    bar_cls.side_effect = bars

    JobClient().wait_for_job(mock_client, job_id, show_progress=True)

    assert bar_cls.call_count == 1
    assert bar_cls.call_args.kwargs["relative_progress"] == 25.0
    assert [c.args for c in bars[0].update.call_args_list] == [
        ("RUNNING", 25.0, "Training epoch 1"),
        ("RUNNING", 50.0, "Training epoch 2"),
        ("Done", 100.0, None),
    ]
    bars[0].finish.assert_called_once_with(success=True, sub_tasks_description=None)


def test_wait_for_job_ignores_step_progress_from_older_servers(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "test-job-older-server"
    responses = [
        {
            "jobId": job_id,
            "progress": 0.375,
            "status": "RUNNING",
            "description": "FP :: Computing embeddings",
            "stepProgress": {"current": 2, "total": 4, "progress": 0.5},
        },
        {"jobId": job_id, "progress": 1.0, "status": "Done", "description": "FP", "stepProgress": None},
    ]

    stub_action_responses(mocker, mock_client, responses)

    bar_cls = mocker.patch("graphdatascience.arrow_client.v2.job_client.TqdmProgressBar")
    bars = [mocker.Mock()]
    bar_cls.side_effect = bars

    JobClient().wait_for_job(mock_client, job_id, show_progress=True)

    assert bar_cls.call_count == 1
    bars[0].update.assert_any_call("RUNNING", 37.5, "Computing embeddings")
    bars[0].finish.assert_called_once_with(success=True, sub_tasks_description=None)


def test_get_summary(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "summary-job-123"
    expected_summary = {"nodeCount": 100, "relationshipCount": 200, "requiredMemory": "1GB"}

    stub_action_responses(mocker, mock_client, [expected_summary])

    result = JobClient.get_summary(mock_client, job_id)

    mock_client.do_action_with_retry.assert_called_once_with(
        "v2/results.summary", JobIdConfig(jobId=job_id).dump_camel()
    )
    assert result == expected_summary


def test_run_job_recovers_when_job_already_started(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "client-job-id"
    endpoint = "v2/test.endpoint"
    config = {"jobId": job_id, "param": "value"}

    status = JobStatus(jobId=job_id, progress=0.5, status="RUNNING", description="")

    # the submission landed but its response was lost, so it must not be sent a second time
    stub_submission_responses(mock_client, [FlightTimedOutError("connection lost")])
    stub_action_responses(mocker, mock_client, [status])

    result = JobClient.run_job(mock_client, endpoint, config)

    assert result == job_id
    assert mock_client.do_action.call_count == 1
    assert mock_client.do_action_with_retry.call_count == 1


def test_run_job_retries_when_job_not_started(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "client-job-id"
    endpoint = "v2/test.endpoint"
    config = {"jobId": job_id, "param": "value"}

    stub_submission_responses(mock_client, [FlightTimedOutError("connection lost"), {"jobId": job_id}])
    stub_action_responses(mocker, mock_client, [ArrowKeyError("job not found")])

    result = JobClient.run_job(mock_client, endpoint, config)

    assert result == job_id
    assert mock_client.do_action.call_count == 2
    assert mock_client.do_action_with_retry.call_count == 1


def test_run_job_raises_after_max_attempts(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    job_id = "client-job-id"
    endpoint = "v2/test.endpoint"
    config = {"jobId": job_id, "param": "value"}

    stub_submission_responses(
        mock_client,
        [FlightTimedOutError("timeout 1"), FlightTimedOutError("timeout 2"), FlightTimedOutError("timeout 3")],
    )
    stub_action_responses(
        mocker,
        mock_client,
        [ArrowKeyError("job not found 1"), ArrowKeyError("job not found 2"), ArrowKeyError("job not found 3")],
    )

    with pytest.raises(FlightTimedOutError):
        JobClient.run_job(mock_client, endpoint, config)

    assert mock_client.do_action.call_count == 3
    assert mock_client.do_action_with_retry.call_count == 3


def test_run_job_generates_job_id_and_retries(mocker: MockerFixture) -> None:
    mock_client = mocker.Mock()
    endpoint = "v2/test.endpoint"
    config = {"param": "value"}

    stub_submission_responses(mock_client, [FlightTimedOutError("timeout 1"), {"jobId": "server-job"}])
    stub_action_responses(mocker, mock_client, [ArrowKeyError("job not found")])

    result = JobClient.run_job(mock_client, endpoint, config)

    assert result == "server-job"
    assert "jobId" in config
    assert mock_client.do_action.call_count == 2
    assert mock_client.do_action_with_retry.call_count == 1
