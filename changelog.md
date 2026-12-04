# Changes in 2.5

## Breaking changes


## New features


- `DbmsConnectionInfo` accepts an already connected `neo4j.Driver` via the new `driver` parameter,
  which can be passed to `GdsSessions.get_or_create`. The driver is not closed by the session.
  `aura_instance_id` is required in this case.

- The `native` and `native_async` projection methods in Aura Graph Analytics accept a new
  `read_concurrency` parameter. It is forwarded to the database and will control the store
  read parallelism on database versions that support it. Current versions ignore it.

## Bug fixes

- `Neo4jQueryRunner.create_for_db` now accepts a `neo4j.auth_management.AuthManager` as `auth` and keeps the
  `auth` it is given when it is passed an existing driver. Previously it was dropped, so drivers that the
  runner opens itself, such as the one for remote projection, connected without credentials.

- Native projections in Aura Graph Analytics (`native` and `native_async`) now apply the
  `concurrency` and `batch_size` you pass. The client sent them in configuration keys the
  database ignores, so the projection always used the database defaults (4 threads, 16384
  rows per batch).

## Improvements

- The `dag` endpoints (`longest_path` and `topological_sort`) now expose the compute-only
  endpoint. It starts the computation as a job without materializing its result, so the
  result can be mutated, written or streamed through the returned handle.
- The `scale_properties` session endpoints now expose the compute-only endpoint. It starts the
  scaling as a job without materializing its result, so that the result can be mutated, written
  or streamed through the returned handle.


## Other changes
