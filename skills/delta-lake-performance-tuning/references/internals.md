# Delta Lake internals (why the tuning levers work)

Condensed from the "Under the Sediments" chapter of *Delta Lake: The Definitive Guide*. Read this to understand *why* the performance guidance in `SKILL.md` holds.

## The transaction log is the single source of truth

The Delta log (`_delta_log/`) is an ordered record of every transaction since the table was created. When a client reads a Delta table it first reads the log to learn which files are currently valid, then reads only those files.

This solves the partial-file problem that plagues plain data lakes: if a write job fails partway and leaves an orphaned `3.parquet` on storage, the transaction was never committed to the log, so no reader ever sees that file. **If it isn't in the log, it never happened.** This is how Delta delivers atomicity — operations complete fully or not at all.

## Commits, JSON files, and versions

- Each commit is written as a JSON file: `000...000000.json`, `000...000001.json`, ... — one per table version, in ascending order.
- A commit is a set of ordered atomic **actions**: update metadata, add file, remove file, set transaction (streaming micro-batch id), change protocol, commit info.
- The state of the table at version N is the replay of commits 0..N. A commit that removes rows records a `remove` of the old file(s) and an `add` of the new file(s) in the *same* JSON commit, so a reader at that version sees a consistent file set.

## MVCC and why deletes/updates write new files

For deletes/updates on object storage it is faster to write new file(s) containing only the surviving rows than to edit existing files in place. This is multi-version concurrency control (MVCC): old file versions remain, so:

- Concurrent readers keep reading a consistent snapshot while a writer commits a new version.
- Time travel works — querying an older version just points at the file set its commit recorded.

The removed files are **soft-deleted (tombstoned)** — still on storage until `VACUUM` physically removes them. This is exactly why `VACUUM` retention must not drop below the window any reader or time-travel query still needs: those "removed" files are what old snapshots point at.

Deletion vectors are an optimization on this: instead of rewriting a whole file to drop a few rows, Delta writes a small vector marking the deleted row positions (merge-on-read), reconciled at read time and materialized later by a rewrite.

## Checkpoints and why log size matters for reads

Replaying thousands of JSON commits to compute current state is slow. Delta periodically writes a **checkpoint** — a Parquet snapshot of the full state — so a reader loads the latest checkpoint and replays only the JSON commits after it. Consequences for tuning:

- Many tiny commits (per-row inserts, tiny microbatches) lengthen the log between checkpoints and slow state reconstruction on every read. Batch writes.
- `delta.logRetentionDuration` controls how long old log entries are kept; `delta.deletedFileRetentionDuration` controls how long tombstoned data files are kept (what VACUUM honors). Both interact with time-travel range.

## Concurrency on S3

Delta's LogStore API requires that a log file becomes visible atomically and that only one writer can create a given commit file. Object stores like S3 historically lacked put-if-absent atomicity, so concurrent writers use the **S3DynamoDBLogStore**: a writer records the commit in DynamoDB (used as a write-ahead log) before/around writing the object to S3; a competing writer sees the in-flight commit and retries with a newer version. Readers can recover an incomplete entry. Without this, concurrent commits to the same table on S3 can conflict unsafely.
