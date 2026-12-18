from __future__ import annotations

from pandas import DataFrame

from graphdatascience.arrow_client.v2.gds_arrow_client import GdsArrowClient
from graphdatascience.progress.progress_bar import NoOpProgressBar, ProgressBar, TqdmProgressBar

from ..arrow_client.authenticated_flight_client import AuthenticatedArrowClient
from ..arrow_client.v2.job_client import JobClient
from ..query_runner.termination_flag import TerminationFlag

_ID_FIELD_RENAMES = {
    "sourceNodeId": "sourceNode",
    "targetNodeId": "targetNode",
}
_TRIPLET_FIELDS = {"sourceNode", "targetNode", "sourceNodeLabels", "targetNodeLabels", "relationshipType"}
_TRIPLET_PROPERTY_PREFIXES = ("sourceNode.", "targetNode.", "relationship.")


def to_triplet_dataframe(relationship_df: DataFrame) -> DataFrame:
    """Translate a construct relationship dataframe into the server's triplet schema."""
    renames: dict[str, str] = {}
    for column in relationship_df.columns:
        if column in _ID_FIELD_RENAMES:
            triplet_field = _ID_FIELD_RENAMES[column]
            if triplet_field in relationship_df.columns:
                raise ValueError(
                    f"Relationship dataframe has both '{column}' and '{triplet_field}' columns; provide only one."
                )
            renames[column] = triplet_field
        elif column in _TRIPLET_FIELDS or column.startswith(_TRIPLET_PROPERTY_PREFIXES):
            continue
        else:
            renames[column] = f"relationship.{column}"

    return relationship_df.rename(columns=renames)


class ArrowV2TripletGraphConstructor:
    def __init__(
        self,
        authenticated_arrow_client: AuthenticatedArrowClient,
        graph_name: str,
        concurrency: int | None = None,
        undirected_relationship_types: list[str] | None = None,
        inverse_indexed_relationship_types: list[str] | None = None,
        batch_size: int = 100_000,
        show_progress: bool = True,
    ):
        self._arrow_client = authenticated_arrow_client
        self._graph_name = graph_name
        self._concurrency = concurrency
        self._undirected_relationship_types = undirected_relationship_types or []
        self._inverse_indexed_relationship_types = inverse_indexed_relationship_types or []
        self._batch_size = batch_size
        self._show_progress = show_progress

    def run(self, relationship_dfs: list[DataFrame]) -> None:
        triplet_dfs = [to_triplet_dataframe(df) for df in relationship_dfs]

        gds_arrow_client = GdsArrowClient(self._arrow_client)
        job_client = JobClient()
        termination_flag = TerminationFlag.create()

        if self._show_progress:
            progress_bar: ProgressBar = TqdmProgressBar(task_name="Constructing graph", relative_progress=0.0)
        else:
            progress_bar = NoOpProgressBar()

        with progress_bar:
            create_job_id: str = gds_arrow_client.create_graph_from_triplets(
                graph_name=self._graph_name,
                undirected_relationship_types=self._undirected_relationship_types,
                inverse_indexed_relationship_types=self._inverse_indexed_relationship_types,
                concurrency=self._concurrency,
            )
            rel_count = sum(df.shape[0] for df in triplet_dfs)

            gds_arrow_client.upload_triplets(
                create_job_id,
                triplet_dfs,
                batch_size=self._batch_size,
                progress_callback=lambda rows_imported: progress_bar.update(
                    sub_tasks_description="Uploading relationships",
                    progress=rows_imported / rel_count if rel_count > 0 else 1.0,
                    status="Running",
                ),
                termination_flag=termination_flag,
            )

            gds_arrow_client.triplet_load_done(create_job_id)

        # will produce a second progress bar to show graph construction on the server side
        job_client.wait_for_job(
            self._arrow_client, create_job_id, termination_flag=termination_flag, show_progress=True
        )
