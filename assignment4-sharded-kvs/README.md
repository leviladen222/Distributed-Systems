# Assignment 4: Sharded Causal KVS

Sharded, causally consistent key-value store with request routing between shards.

## What this project does

- Partitions keys across shards using consistent hashing.
- Routes client requests to the shard responsible for each key.
- Preserves causal metadata while replicating within shards.
- Supports view changes and data movement when shard membership changes.

## Main files

- `app.py`: Sharding, proxying, causal consistency, and replication logic.
- `docker-compose.yml`: Multi-shard local deployment.
- `tests/`: Assignment test assets.
