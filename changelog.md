# Changes in 2.6

## Breaking changes


## New features

- `gds.graph.construct` can construct a graph from relationship dataframes only on Aura Graph
  Analytics (GDS sessions). Omit the node dataframes and the nodes are created implicitly from the
  node ids referenced in the relationship dataframes. Triplet-native columns such as
  `sourceNodeLabels` and `sourceNode.<property>` pass through unchanged to label the implicit nodes
  and add node properties.


## Bug fixes


## Improvements

- Progress for Aura Graph Analytics jobs that run in steps is shown as a single progress bar for the
  whole job, with the current step as the task description, instead of one bar per step.


## Other changes
