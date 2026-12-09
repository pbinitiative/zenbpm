-- Unix millis at which the process definition was archived, NULL while it is
-- not. No new instance starts from an archived definition, and the latest
-- version of its process, which an instance started by the process id or a
-- call activity takes, is the newest version which is not archived.
ALTER TABLE process_definition ADD COLUMN archived_at INTEGER;
