---
sidebar_position: 6
description: "How ZenBPM stores its state in rqlite, a distributed database built on SQLite, and how to stream changes out with rqlite Change Data Capture."
---
# Storage
[RqLite](https://rqlite.io/) is used as a storage layer. Read more about partitions in [cluster section](./cluster.md)

RqLite is a distributed relational database that combines the simplicity of SQLite with the robustness of a fault-tolerant, highly available system. It's developer-friendly, exceptionally easy to operate, and it's designed for reliability with minimal complexity.

We use the most important parts of the RqLite project as our storage solution.
[RqLite documentation](https://rqlite.io/docs/guides/config/) is a great resource to see most of the configuration possibilities.

RqLite Change Data Capture can be enabled with `cluster.cdc.enabled` and
`cluster.cdc.output`, or with `RQLITE_CDC_ENABLED` and `RQLITE_CDC_OUTPUT`.
Set the required stable source identifier with `cluster.cdc.serviceId`,
`RQLITE_CDC_SERVICE_ID`, or `service_id` in an advanced output settings file.
The output accepts an HTTP(S) endpoint, `stdout`, or a path to an advanced JSON
output settings file. CDC exports changes only; it
does not create an initial snapshot or backfill existing rows. Every voting
replica must use the same endpoint and compatible CDC settings. See the
[configuration reference](configuration.md#rqlite-change-data-capture) for
service identifiers, safe endpoint cutover, setup, and delivery semantics.

An upgrade of the engine can add columns to its tables. The change stream
carries a new column from the first row the upgraded engine writes, so a
consumer which maps the rows onto tables of a fixed schema has to gain the
column before the upgrade. The reporting schema of the local stack in `.dev`
is such a consumer: its function refuses a row with a column the reporting
table does not have, so the batch which carries it is not acknowledged, and
delivering it again does not get it applied either. Add the columns to a
reporting database which is kept across the upgrade before starting the new
engine:

| Added with | Column | Statement for the `.dev` reporting schema |
| --- | --- | --- |
| [FEEL expressions in timer events](./bpmn/supported-elements/events/timer-events.md#feel-expressions) | `timer.resolved_cycle`: the cycle a `timeCycle` expression evaluated to, `NULL` for every other timer | `ALTER TABLE reporting.timer ADD COLUMN IF NOT EXISTS resolved_cycle TEXT;` |
| [Archiving processes](./bpmn/bpmn-engine.md#archiving-and-deleting-processes) | `process_definition.archived_at`: the unix millis at which the definition was archived, `NULL` while it is not | `ALTER TABLE reporting.process_definition ADD COLUMN IF NOT EXISTS archived_at BIGINT;` |

An upgrade can also add a table. The function of a reporting database kept across the upgrade skips the rows of a table it does not know, so nothing stops. To report them, create the table and run the definition of `reporting.apply_cdc_event` from `postgres-init.sql` again, which lists the table:

| Added with | Table | Statement for the `.dev` reporting schema |
| --- | --- | --- |
| [Deleting processes](./bpmn/bpmn-engine.md#archiving-and-deleting-processes) | `process_definition_deletion`: the keys of the deleted process definitions, with the unix millis of their deletion | `CREATE TABLE IF NOT EXISTS reporting.process_definition_deletion (key BIGINT PRIMARY KEY, deleted_at BIGINT NOT NULL);` |

:::note[Future plans]
We plan to expose the RqLite endpoints on the system path so that the users can use those endpoints to interact with the database directly.
:::
