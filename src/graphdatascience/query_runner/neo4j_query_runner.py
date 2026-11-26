from __future__ import annotations

import logging
import re
import time
import warnings
from typing import Any, NamedTuple

import neo4j
from neo4j import Address
from neo4j.auth_management import AuthManager
from pandas import DataFrame
from tenacity import retry, retry_if_exception, stop_after_delay, wait_fixed

from graphdatascience.call_parameters import CallParameters
from graphdatascience.error.gds_not_installed import GdsNotFound
from graphdatascience.error.unable_to_connect import UnableToConnectError
from graphdatascience.progress.query_progress_logger import QueryProgressLogger
from graphdatascience.query_runner.db_environment_resolver import DbEnvironmentResolver
from graphdatascience.query_runner.query_mode import QueryMode
from graphdatascience.query_runner.query_runner import QueryRunner
from graphdatascience.query_runner.query_type import QueryType
from graphdatascience.retry_utils.neo4j_retry_helper import is_retryable_neo4j_exception
from graphdatascience.version import __version__
from graphdatascience.versions import SemanticVersion, ServerVersion


def _skip_gds_deprecated_field(record: logging.LogRecord) -> bool:
    return not ("The query used a deprecated field from a procedure" in record.msg and "by 'gds." in record.msg)


def _skip_gds_deprecated_procedure(record: logging.LogRecord) -> bool:
    return not ("The procedure has a deprecated field" in record.msg and "gds." in record.msg)


class Neo4jQueryRunner(QueryRunner):
    _AURA_DS_PROTOCOL = "neo4j+s"
    _LOG_POLLING_INTERVAL = 0.5
    _NEO4J_DRIVER_VERSION = SemanticVersion.from_string(neo4j.__version__)
    _warnings_filters_configured = False
    # a healthy endpoint answers verification in well under a second; a short
    # window fails fast so the retry re-attempts the exchange instead of waiting
    # out the driver-level acquisition timeout
    _VERIFY_CONNECTION_ACQUISITION_TIMEOUT = 10.0

    @staticmethod
    def create_for_db(
        endpoint: str | neo4j.Driver,
        auth: tuple[str, str] | neo4j.Auth | AuthManager | None = None,
        aura_ds: bool = False,
        database: str | None = None,
        bookmarks: neo4j.Bookmarks | None = None,
        show_progress: bool = True,
        config: dict[str, Any] | None = None,
    ) -> Neo4jQueryRunner:
        if isinstance(endpoint, str):
            if config is None:
                config = {}

            config["user_agent"] = f"neo4j-graphdatascience-v{__version__}"

            if aura_ds:
                Neo4jQueryRunner._configure_aura(config)

            driver = neo4j.GraphDatabase.driver(endpoint, auth=auth, database=database, **config)

            query_runner = Neo4jQueryRunner(
                driver,
                Neo4jQueryRunner.parse_protocol(endpoint),
                auth,
                auto_close=True,
                bookmarks=bookmarks,
                config=config,
                database=database,
                show_progress=show_progress,
            )

        elif isinstance(endpoint, neo4j.Driver):
            protocol = "neo4j+s" if endpoint.encrypted else "bolt"
            query_runner = Neo4jQueryRunner(
                endpoint,
                protocol,
                auth,
                auto_close=False,
                bookmarks=bookmarks,
                database=database,
                show_progress=show_progress,
            )
        else:
            raise ValueError(f"Invalid endpoint type: {type(endpoint)}")

        return query_runner

    @staticmethod
    def uri_from_driver(driver: neo4j.Driver) -> str:
        """
        Best-effort reconstruction of the URI a driver was created with.

        The driver has no public accessor for it. Host and port are taken from its initial address,
        the scheme from its type and TLS setting. Certificate trust (`+s` vs `+ssc`) cannot be recovered.
        """
        if isinstance(driver, neo4j.Neo4jDriver):
            scheme = "neo4j"
            address = driver.initial_addresses[0]
        else:
            scheme = "bolt"
            # direct drivers have no public accessor for their address
            address = driver._pool.address  # type: ignore[attr-defined]
        host, port = address[:2]
        if driver.encrypted:
            scheme += "+s"
        if ":" in host:
            host = f"[{host}]"
        return f"{scheme}://{host}:{port}"

    @staticmethod
    def create_for_session(
        endpoint: str,
        auth: tuple[str, str] | neo4j.Auth | None = None,
        show_progress: bool = True,
    ) -> Neo4jQueryRunner:
        driver_config: dict[str, Any] = {"user_agent": f"neo4j-graphdatascience-v{__version__}"}

        Neo4jQueryRunner._configure_aura(driver_config)

        driver = neo4j.GraphDatabase.driver(endpoint, auth=auth, **driver_config)

        query_runner = Neo4jQueryRunner(
            driver,
            Neo4jQueryRunner.parse_protocol(endpoint),
            auth,
            auto_close=True,
            show_progress=show_progress,
            bookmarks=None,
            config=driver_config,
            # we need to explicitly set this as the default value is None
            # database in the session is always neo4j
            database="neo4j",
            instance_description="GDS Session",
        )

        return query_runner

    @staticmethod
    def _configure_aura(config: dict[str, Any]) -> None:
        # defaults as documented in https://support.neo4j.com/s/article/1500001173021-How-to-handle-Session-Expired-Errors-while-connecting-to-Neo4j-Aura
        config.setdefault("max_connection_lifetime", 60 * 50)  # 50 minutes
        config.setdefault("keep_alive", True)
        config.setdefault("max_connection_pool_size", 50)
        config.setdefault("liveness_check_timeout", 60 * 5)  # 5 minutes

    @staticmethod
    def parse_protocol(endpoint: str) -> str:
        protocol_match = re.match(r"^([^:]+)://", endpoint)
        if not protocol_match:
            raise ValueError(f"Invalid endpoint URI format: {endpoint}")
        return protocol_match.group(1)

    def __init__(
        self,
        driver: neo4j.Driver,
        protocol: str,
        auth: tuple[str, str] | neo4j.Auth | AuthManager | None = None,
        config: dict[str, Any] = {},
        database: str | None = neo4j.DEFAULT_DATABASE,
        auto_close: bool = False,
        bookmarks: neo4j.Bookmarks | None = None,
        show_progress: bool = True,
        instance_description: str = "Neo4j DBMS",
    ):
        self._driver = driver
        self._protocol = protocol
        self._auth = auth
        self._config = config
        self._auto_close = auto_close
        self._database = database
        self._logger = logging.getLogger()
        self._bookmarks = bookmarks
        self._last_bookmarks: neo4j.Bookmarks | None = None
        self._server_version: ServerVersion | None = None
        self._show_progress = show_progress
        self._progress_logger = QueryProgressLogger(self.__run_cypher_simplified_for_query_progress_logger)
        self._instance_description = instance_description

    def __run_cypher_simplified_for_query_progress_logger(
        self, query: str, database: str | None, params: dict[str, Any] | None = None
    ) -> DataFrame:
        # progress logging should not retry a lot as it periodically fetches the latest progress anyway
        connectivity_retry_config = Neo4jQueryRunner.ConnectivityRetriesConfig(max_retries=2)
        # not using retryable cypher as failing is okay
        return self.run_cypher(
            query=query,
            query_type=QueryType.USER_TRANSPILED,
            params=params,
            database=database,
            mode=QueryMode.READ,
            connectivity_retry_config=connectivity_retry_config,
        )

    def get_auth(self) -> tuple[str, str] | None:
        if isinstance(self._auth, neo4j.Auth):
            return self._auth.principal, self._auth.credentials
        if isinstance(self._auth, AuthManager):
            return None
        return self._auth

    def resolve_hosted_in_aura(self) -> bool:
        self.hosted_in_aura = DbEnvironmentResolver.hosted_in_aura(self)
        return self.hosted_in_aura

    # only use for user defined queries, and queries changing the GDS in-memory state
    def run_cypher(
        self,
        query: str,
        query_type: QueryType,
        params: dict[str, Any] | None = None,
        database: str | None = None,
        mode: QueryMode | None = None,
        custom_error: bool = True,
        connectivity_retry_config: ConnectivityRetriesConfig | None = None,
    ) -> DataFrame:
        if params is None:
            params = {}

        if mode is None:
            mode = QueryMode.WRITE

        if database is None:
            database = self._database

        if connectivity_retry_config is None:
            connectivity_retry_config = Neo4jQueryRunner.ConnectivityRetriesConfig()
        self._verify_connectivity(database=database, retry_config=connectivity_retry_config)

        with self._driver.session(
            database=database,
            bookmarks=self.bookmarks(),
            default_access_mode=mode.neo4j_access_mode(),
        ) as session:
            try:
                result = session.run(self._wrap_query(query, query_type), params)
            except Exception as e:
                raise e

            self.__configure_warnings_filter()

            df = result.to_df()

            self._last_bookmarks = session.last_bookmarks()

            result_summary = result.consume()
            self._handle_notifications(result_summary)

            return df

    # better retry mechanism than run_cypher. The neo4j driver handles retryable errors internally
    def run_retryable_cypher(
        self,
        query: str,
        query_type: QueryType,
        params: dict[str, Any] | None = None,
        database: str | None = None,
        mode: QueryMode | None = None,
        custom_error: bool = True,
        connectivity_retry_config: ConnectivityRetriesConfig | None = None,
    ) -> DataFrame:
        if not database:
            database = self._database

        if not mode:
            routing = neo4j.RoutingControl.WRITE
        else:
            routing = mode.neo4j_routing()

        try:
            bookmark_manager = neo4j.GraphDatabase.bookmark_manager(self.bookmarks())

            result = self._driver.execute_query(
                query_=self._wrap_query(query, query_type),
                parameters_=params,
                database_=database,
                result_transformer_=neo4j.Result.to_df,
                bookmark_manager_=bookmark_manager,
                routing_=routing,
            )

            self._last_bookmarks = neo4j.Bookmarks.from_raw_values(bookmark_manager.get_bookmarks())

            return result
        except Exception as e:
            raise e

    def call_function(
        self,
        endpoint: str,
        query_type: QueryType = QueryType.USER_TRANSPILED,
        params: CallParameters | None = None,
        custom_error: bool = True,
    ) -> Any:
        if params is None:
            params = CallParameters()
        query = f"RETURN {endpoint}({params.placeholder_str()})"

        # we can use retryable cypher as we expect all gds functions to be idempotent
        return self.run_retryable_cypher(
            query, query_type, params, custom_error=custom_error, mode=QueryMode.READ
        ).squeeze()

    def call_procedure(
        self,
        endpoint: str,
        query_type: QueryType = QueryType.USER_TRANSPILED,
        params: CallParameters | None = None,
        yields: list[str] | None = None,
        database: str | None = None,
        mode: QueryMode = QueryMode.READ,
        logging: bool = False,
        retryable: bool = False,
        custom_error: bool = True,
    ) -> DataFrame:
        if params is None:
            params = CallParameters()

        yields_clause = "" if yields is None else " YIELD " + ", ".join(yields)
        query = f"CALL {endpoint}({params.placeholder_str()}){yields_clause}"

        def run_cypher_query() -> DataFrame:
            if retryable:
                return self.run_retryable_cypher(
                    query, query_type, params, database, custom_error=custom_error, mode=mode
                )
            else:
                return self.run_cypher(query, query_type, params, database, custom_error=custom_error)

        job_id = None if not params else params.get_job_id()
        if self._resolve_show_progress(logging) and job_id:
            return self._progress_logger.run_with_progress_logging(run_cypher_query, job_id, database)
        else:
            return run_cypher_query()

    def _resolve_show_progress(self, show_progress: bool) -> bool:
        return self._show_progress and show_progress

    def server_version(self) -> ServerVersion:
        if self._server_version:
            return self._server_version

        try:
            server_version_string = self.call_function("gds.version", query_type=QueryType.SYSTEM, custom_error=False)
            server_version = ServerVersion.from_string(server_version_string)
            self._server_version = server_version
            return server_version
        except Exception as e:
            if "Unknown function 'gds.version'" in str(e):
                # Some Python versions appear to not call __del__ of self._query_runner when an exception
                # is raised, so we have to close the driver manually.
                self.close()

                raise GdsNotFound(
                    f"""The Graph Data Science library is not correctly installed on the {self._instance_description}.
                    Please refer to https://neo4j.com/docs/graph-data-science/current/installation/.
                    """
                )

            raise UnableToConnectError(e)

    def encrypted(self) -> bool:
        return self._driver.encrypted

    def driver_config(self) -> dict[str, Any]:
        return self._config

    def db_driver(self) -> neo4j.Driver:
        return self._driver

    def _handle_notifications(self, result_summary: neo4j.ResultSummary) -> None:
        if self._NEO4J_DRIVER_VERSION < SemanticVersion(6, 0, 0):
            notifications = result_summary.notifications
            if notifications:
                for notification in notifications:
                    self._forward_cypher_notification(notification)
        if self._NEO4J_DRIVER_VERSION >= SemanticVersion(6, 0, 0):
            status_objects = result_summary.gql_status_objects
            for status in status_objects:
                if status.raw_classification == "DEPRECATION" and not re.match(
                    r"(.*returned by the procedure.*)|(.*procedure field deprecated.*)", status.status_description
                ):
                    warnings.warn(DeprecationWarning(status.status_description))

    def _forward_cypher_notification(self, notification: dict[str, Any]) -> None:
        # (see https://neo4j.com/docs/status-codes/current/notifications/ for more details)
        severity = notification["severity"]
        if severity == "WARNING":
            if "deprecated field" in notification["description"] and "procedure" in notification["description"]:
                # the client does not expose YIELD fields so we just skip these warnings for now
                return

            if "deprecated" in notification["description"]:
                warning: Warning = DeprecationWarning(notification["description"])
            else:
                warning = RuntimeWarning(notification["description"])
            warnings.warn(warning)
        elif severity == "INFORMATION":
            self._logger.info(notification)

    def set_database(self, database: str) -> None:
        self._database = database

    def set_bookmarks(self, bookmarks: Any | None) -> None:
        self._bookmarks = bookmarks

    def close(self) -> None:
        if self._auto_close:
            self._driver.close()

    def database(self) -> str | None:
        return self._database

    def bookmarks(self) -> Any | None:
        return self._bookmarks

    def last_bookmarks(self) -> Any | None:
        return self._last_bookmarks

    def __del__(self) -> None:
        if self._auto_close:
            self._driver.close()

    def set_show_progress(self, show_progress: bool) -> None:
        self._show_progress = show_progress

    def cloneWithoutRouting(self, host: str, port: int) -> Neo4jQueryRunner:
        protocol = self._protocol.replace("neo4j", "bolt")
        endpoint = "{}://{}:{}".format(protocol, host, port)
        driver = neo4j.GraphDatabase.driver(endpoint, auth=self._auth, **self.driver_config())

        return Neo4jQueryRunner(
            driver=driver,
            protocol=protocol,
            auth=self._auth,
            config=self._config,
            database=self._database,
            auto_close=True,
            bookmarks=self._bookmarks,
            show_progress=self._show_progress,
            instance_description=self._instance_description,
        )

    def read_connection_info(self) -> Address:
        # A trivial read tells us which member the routing driver picks. We return the
        # unresolved address (hostname) so direct connections pass TLS hostname verification.
        result = self._driver.execute_query(
            "RETURN 1",
            database_=self._database,
            routing_=QueryMode.READ.neo4j_routing(),
        )
        address = result.summary.server.address
        return getattr(address, "_unresolved", address)

    @retry(retry=retry_if_exception(is_retryable_neo4j_exception), stop=stop_after_delay(60), wait=wait_fixed(2))
    def verify_connectivity(self) -> None:
        self._suppress_verify_config_warnings()
        self._driver.verify_connectivity(connection_acquisition_timeout=self._VERIFY_CONNECTION_ACQUISITION_TIMEOUT)

    @retry(retry=retry_if_exception(is_retryable_neo4j_exception), stop=stop_after_delay(60), wait=wait_fixed(2))
    def verify_authentication(self) -> None:
        self._suppress_verify_config_warnings()
        self._driver.verify_authentication(connection_acquisition_timeout=self._VERIFY_CONNECTION_ACQUISITION_TIMEOUT)

    def _suppress_verify_config_warnings(self) -> None:
        # the per-call config kwargs are a driver preview feature
        if self._NEO4J_DRIVER_VERSION < SemanticVersion(6, 0, 0):
            warnings.filterwarnings(
                "ignore",
                category=neo4j.ExperimentalWarning,
                message=(
                    r"^All configuration key-word arguments (to verify_connectivity|but auth to "
                    r"verify_authentication)\(\) are experimental\."
                ),
            )
        else:
            warnings.filterwarnings(
                "ignore",
                category=neo4j.warnings.PreviewWarning,  # type: ignore[attr-defined]
                message=(
                    r"^Passing key-word arguments( except 'auth')? to "
                    r"(verify_connectivity|verify_authentication)\(\) is a preview feature\."
                ),
            )

    def _verify_connectivity(
        self, database: str | None, retry_config: Neo4jQueryRunner.ConnectivityRetriesConfig
    ) -> None:
        # TODO allow for optional func to call (check session status on failure)
        if database is None:
            database = self._database

        exception = None
        retrys = 0
        while retrys < retry_config.max_retries:
            try:
                self._suppress_verify_config_warnings()

                self._driver.verify_connectivity(database=database)
                break
            except neo4j.exceptions.DriverError as e:
                exception = e
                if retrys % retry_config.warn_interval == 0:
                    self._logger.warning(f"Unable to connect to the {self._instance_description}. Trying again...")

                time.sleep(retry_config.wait_time)
                retrys += 1

                continue

        if retrys == retry_config.max_retries:
            raise UnableToConnectError(f"Unable to connect to the {self._instance_description}") from exception

    def __configure_warnings_filter(self) -> None:
        notifications_logger = logging.getLogger("neo4j.notifications")
        # the client does not expose YIELD fields so we just skip these warnings for now
        if _skip_gds_deprecated_field not in notifications_logger.filters:
            notifications_logger.addFilter(_skip_gds_deprecated_field)
        if _skip_gds_deprecated_procedure not in notifications_logger.filters:
            notifications_logger.addFilter(_skip_gds_deprecated_procedure)

        if Neo4jQueryRunner._warnings_filters_configured:
            return
        warnings.filterwarnings(
            "ignore",
            message=r"^pandas support is experimental and might be changed or removed in future versions$",
        )
        # neo4j 2025.04
        warnings.filterwarnings("ignore", message=r".*The procedure has a deprecated field.*by 'gds.*")
        # neo4j driver 6.0
        warnings.filterwarnings("ignore", message=r".*returned by the procedure.* is deprecated.*")
        warnings.filterwarnings("ignore", message=r".*procedure field deprecated..*")
        Neo4jQueryRunner._warnings_filters_configured = True

    def _wrap_query(self, query: str, query_type: QueryType) -> neo4j.Query:
        return neo4j.Query(
            text=query,  # type: ignore[assignment]
            metadata={"app": f"gds-v{__version__}", "type": query_type.value},
        )

    class ConnectivityRetriesConfig(NamedTuple):
        max_retries: int = 600
        wait_time: int = 1
        warn_interval: int = 10
