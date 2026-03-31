# Assignment 2: Primary-Backup KVS

Replicated key-value store that uses a primary-backup view.

## What this project does

- Accepts a dynamic node view and elects the primary (lowest node id).
- Forwards writes to the primary when requests arrive at backups.
- Replicates `PUT` and `DELETE` operations from primary to backups.
- Syncs backup state from the primary when view changes occur.

## Main files

- `app.py`: View management, forwarding, replication, and sync logic.
- `docker-compose.yml`: Multi-node local deployment setup.
- `Dockerfile`: Container build instructions.
