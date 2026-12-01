# Changes in 2.5

## Breaking changes


## New features


## Bug fixes

- `Neo4jQueryRunner.create_for_db` now accepts a `neo4j.auth_management.AuthManager` as `auth` and keeps the
  `auth` it is given when it is passed an existing driver. Previously it was dropped, so drivers that the
  runner opens itself, such as the one for remote projection, connected without credentials.

## Improvements

- The `dag` endpoints (`longest_path` and `topological_sort`) now expose the compute-only
  endpoint. It starts the computation as a job without materializing its result, so the
  result can be mutated, written or streamed through the returned handle.
- The `scale_properties` session endpoints now expose the compute-only endpoint. It starts the
  scaling as a job without materializing its result, so that the result can be mutated, written
  or streamed through the returned handle.


## Other changes
