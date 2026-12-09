-- The keys of the process definitions deleted on this partition, with the unix
-- millis of their deletion. A deployment which the cluster allocated before it
-- deleted the process, and which reaches the partition only after the
-- deletion, finds the key here and is refused instead of storing the deleted
-- definition again. A definition stored under the key again on purpose, put
-- back after its deletion failed or imported by a restore, removes the row
-- first.
CREATE TABLE process_definition_deletion (
    key INTEGER PRIMARY KEY,
    deleted_at INTEGER NOT NULL
);

-- The insert of a definition checks the row itself, so that a deletion
-- between a check of the key by the engine and the insert, on a node which led
-- the partition meanwhile, does not let the definition back. The partition
-- maps the message to storage.ErrProcessDefinitionDeleted.
CREATE TRIGGER process_definition_not_deleted
BEFORE INSERT ON process_definition
WHEN EXISTS (SELECT 1 FROM process_definition_deletion WHERE key = NEW.key)
BEGIN
    SELECT RAISE(ABORT, 'process definition is deleted');
END;
