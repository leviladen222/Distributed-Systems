# Assignment 3: Causally Consistent KVS

Distributed key-value store that enforces causal consistency across replicas.

## What this project does

- Tracks causal dependencies using vector-clock-style metadata.
- Rejects or delays operations that violate causal order.
- Replicates updates across the current view of nodes.
- Exposes APIs for reading with causal context and writing with dependency metadata.

## Main files

- `app.py`: Causal metadata handling, consistency checks, and replication.
- `docker-compose.yml`: Multi-node run configuration.
- `tests2/`: Assignment test assets.
