# Changes in 2.5

## Breaking changes


## New features


## Bug fixes


## Improvements

- The `dag` endpoints (`longest_path` and `topological_sort`) now expose the compute-only
  endpoint. It starts the computation as a job without materializing its result, so the
  result can be mutated, written or streamed through the returned handle.


## Other changes
