from unittest.mock import MagicMock, patch

from neo4j import Driver, GraphDatabase
from neo4j.auth_management import AuthManagers

from graphdatascience.query_runner.neo4j_query_runner import Neo4jQueryRunner


def test_clone_without_routing_always_auto_closes() -> None:
    auth = ("neo4j", "password")
    parent_driver = GraphDatabase.driver("bolt://localhost:7687", auth=auth)
    try:
        parent = Neo4jQueryRunner(
            driver=parent_driver,
            protocol="bolt",
            auth=auth,
            auto_close=False,
        )

        mock_clone_driver = MagicMock()
        with patch.object(GraphDatabase, "driver", return_value=mock_clone_driver):
            clone = parent.cloneWithoutRouting("localhost", 7687)

        assert clone._auto_close is True  # type: ignore[attr-defined]
        clone.close()
        mock_clone_driver.close.assert_called_once()
    finally:
        parent_driver.close()


def test_clone_without_routing_authenticates_with_the_auth_manager_of_an_existing_driver() -> None:
    auth_manager = AuthManagers.static(("neo4j", "password"))
    parent_driver = MagicMock(spec=Driver, encrypted=True)

    parent = Neo4jQueryRunner.create_for_db(parent_driver, auth=auth_manager)

    with patch.object(GraphDatabase, "driver", return_value=MagicMock()) as new_driver:
        clone = parent.cloneWithoutRouting("localhost", 7687)

    assert new_driver.call_args.kwargs["auth"] is auth_manager
    assert clone._auth is auth_manager  # type: ignore[attr-defined]


def test_get_auth_has_no_static_credentials_for_an_auth_manager() -> None:
    parent_driver = MagicMock(spec=Driver, encrypted=True)

    parent = Neo4jQueryRunner.create_for_db(parent_driver, auth=AuthManagers.static(("neo4j", "password")))

    assert parent.get_auth() is None
