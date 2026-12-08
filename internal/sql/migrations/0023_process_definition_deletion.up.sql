-- The keys of the process definitions deleted on this partition, with the unix
-- millis of their deletion. A deployment which the cluster allocated before it
-- deleted the process, and which reaches the partition only after the
-- deletion, finds the key here and is refused instead of storing the deleted
-- definition again. A definition stored under the key again, as a restore may
-- do, is no longer deleted: storing it removes the row.
CREATE TABLE process_definition_deletion (
    key INTEGER PRIMARY KEY,
    deleted_at INTEGER NOT NULL
);
