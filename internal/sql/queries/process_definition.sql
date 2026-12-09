-- name: SaveProcessDefinition :exec
INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum,  bpmn_process_name, version_tag)
    VALUES (?, ?, ?, ?, ?, ?, ?);

-- name: FindProcessDefinitions :many
SELECT
  pd."key",
  pd.version,
  pd.bpmn_process_id,
  pd.bpmn_process_name,
  pd.version_tag,
  pd.archived_at,
  COUNT(*) OVER() AS total_count
FROM process_definition AS pd
WHERE
-- force sqlc to keep sort param
  CASE WHEN @sort IS NULL THEN 1 ELSE 1 END
  AND
    CASE WHEN @bpmn_process_id_filter IS NOT NULL THEN
        pd.bpmn_process_id = CAST(@bpmn_process_id_filter AS TEXT)
    ELSE
        1
    END
  AND
    CASE WHEN @search IS NOT NULL AND @search != "" THEN
       lower(pd.bpmn_process_id) LIKE concat('%', lower(@search), '%')
       OR lower(pd.bpmn_process_name) LIKE concat('%', lower(@search), '%')
    ELSE
        1
    END
  AND (
    CAST(@only_latest AS INTEGER) = 0
    OR pd.version = (
      SELECT MAX(pd2.version)
      FROM process_definition AS pd2
      WHERE pd2.bpmn_process_id = pd.bpmn_process_id
        AND (CAST(@bpmn_process_id_filter AS TEXT) IS NULL OR pd2.bpmn_process_id = CAST(@bpmn_process_id_filter AS TEXT))
    )
  )
ORDER BY
-- workaround for sqlc does not replace params in order by
  CASE CAST(?1 AS TEXT) WHEN 'version_asc'  THEN pd.version END ASC,
  CASE CAST(?1 AS TEXT) WHEN 'version_desc' THEN pd.version END DESC,
  CASE CAST(?1 AS TEXT) WHEN 'key_asc' THEN pd."key" END ASC,
  CASE CAST(?1 AS TEXT) WHEN 'key_desc' THEN pd."key" END DESC,
  CASE CAST(?1 AS TEXT) WHEN 'bpmnProcessId_asc' THEN pd.bpmn_process_id END ASC,
  CASE CAST(?1 AS TEXT) WHEN 'bpmnProcessId_desc' THEN pd.bpmn_process_id END DESC,
  CASE CAST(?1 AS TEXT) WHEN 'bpmnProcessName_asc' THEN pd.bpmn_process_name END ASC,
  CASE CAST(?1 AS TEXT) WHEN 'bpmnProcessName_desc' THEN pd.bpmn_process_name END DESC,
  CASE CAST(?1 AS TEXT) WHEN 'name_asc' THEN pd.bpmn_process_name END ASC,
  CASE CAST(?1 AS TEXT) WHEN 'name_desc' THEN pd.bpmn_process_name END DESC,
  pd."key" DESC

LIMIT @limit
OFFSET @offset;

-- name: FindAllProcessDefinitions :many
SELECT
    *
FROM
    process_definition
ORDER BY
    version DESC;



-- name: FindProcessDefinitionByKey :one
SELECT
    *
FROM
    process_definition
WHERE
    key = @key;

-- name: FindLatestProcessDefinitionById :one
-- Returns the newest version of the process which is not archived.
SELECT
    *
FROM
    process_definition
WHERE
    bpmn_process_id = @bpmn_process_id
    AND archived_at IS NULL
ORDER BY
    version DESC,
    "key" DESC
LIMIT 1;

-- name: FindProcessDefinitionByIdAndVersion :one
SELECT
    *
FROM
    process_definition
WHERE
    bpmn_process_id = @bpmn_process_id
    AND version = @version;

-- name: FindLatestProcessDefinitionByIdAndVersionTag :one
-- Returns the highest-version definition whose version_tag matches the supplied
-- value exactly. The partial index on (id, version_tag) accelerates this lookup;
-- the explicit ORDER BY acts as a defensive tiebreaker.
SELECT
    *
FROM
    process_definition
WHERE
    bpmn_process_id = @bpmn_process_id
    AND version_tag = @version_tag
ORDER BY
    version DESC,
    "key" DESC
LIMIT 1;

-- name: FindProcessDefinitionsById :many
SELECT
    *
FROM
    process_definition
WHERE
    bpmn_process_id = @bpmn_process_ids
ORDER BY
    version ASC,
    "key" ASC;

-- name: FindProcessDefinitionsByKeys :many
SELECT
    *
FROM
    process_definition
WHERE
    key IN (sqlc.slice('keys'));

-- name: GetElementStatisticsByProcessDefinitionKey :many
WITH active_tokens AS (
    SELECT
        et.element_id,
        COUNT(*) AS active_count,
        0         AS incident_count
    FROM
        execution_token AS et
        INNER JOIN process_instance AS pi ON et.process_instance_key = pi.key
    WHERE
        pi.process_definition_key = @process_definition_key
        AND et.state IN (1, 2) -- TokenStateRunning, TokenStateWaiting
        AND NOT EXISTS (
            SELECT 1 FROM process_instance AS child
            WHERE child.parent_process_execution_token = et.key
              AND child.process_type = 4  -- MultiInstance
              AND child.state = 1         -- Active
        )
    GROUP BY
        et.element_id
),
active_incidents AS (
    SELECT
        i.element_id,
        0         AS active_count,
        COUNT(*) AS incident_count
    FROM
        incident AS i
        INNER JOIN process_instance AS pi ON i.process_instance_key = pi.key
    WHERE
        pi.process_definition_key = @process_definition_key
        AND i.resolved_at IS NULL
    GROUP BY
        i.element_id
),
combined AS (
    SELECT element_id, active_count, incident_count FROM active_tokens
    UNION ALL
    SELECT element_id, active_count, incident_count FROM active_incidents
)
SELECT
    element_id,
    CAST(SUM(active_count)   AS INTEGER) AS active_count,
    CAST(SUM(incident_count) AS INTEGER) AS incident_count
FROM
    combined
GROUP BY
    element_id;

-- name: FindProcessDefinitionStatistics :many
-- with_incident_count is the number of process instances that have at least one
-- directly associated unresolved incident. Each instance is counted once,
-- regardless of its state or number of unresolved incidents.
WITH filtered_definitions AS (
  SELECT
    pd."key",
    pd.version,
    pd.bpmn_process_id,
    pd.bpmn_process_name
  FROM process_definition AS pd
  WHERE
    -- force sqlc to keep sort param
    CASE WHEN @sort IS NULL THEN 1 ELSE 1 END
    -- search filter (partial match on bpmn_process_name or bpmn_process_id)
    AND
      CASE WHEN @search IS NOT NULL AND @search != "" THEN
          lower(pd.bpmn_process_id) LIKE concat('%', lower(@search), '%')
          OR lower(pd.bpmn_process_name) LIKE concat('%', lower(@search), '%')
      ELSE
          1
      END
    -- onlyLatest filter
    AND (
      CAST(@only_latest AS INTEGER) = 0
      OR pd.version = (
        SELECT MAX(pd2.version)
        FROM process_definition AS pd2
        WHERE pd2.bpmn_process_id = pd.bpmn_process_id
      )
    )
    -- bpmnProcessId IN filter (JSON array; NULL/[] => no filter)
    AND (
        sqlc.narg('bpmn_process_id_in_json') IS NULL
        OR json_array_length(sqlc.narg('bpmn_process_id_in_json')) = 0
        OR pd.bpmn_process_id IN (
            SELECT value
            FROM json_each(?6)  -- TODO: sqlc.narg('bpmn_process_id_in_json') dont work here, use ?6 instead
        )
    )

    -- definitionKey IN filter (JSON array; NULL/[] => no filter)
    AND (
        sqlc.narg('definition_key_in_json') IS NULL
        OR json_array_length(sqlc.narg('definition_key_in_json')) = 0
        OR pd."key" IN (
            SELECT value
            FROM json_each(?7) -- TODO: sqlc.narg('definition_key_in_json') dont work here, use ?7 instead
        )
    )
),
instance_counts AS (
  SELECT
    pi.process_definition_key,
    COUNT(*) AS total_instances,
    SUM(CASE WHEN pi.state = 1 THEN 1 ELSE 0 END) AS active_count,
    SUM(CASE WHEN pi.state = 4 THEN 1 ELSE 0 END) AS completed_count,
    SUM(CASE WHEN pi.state = 9 THEN 1 ELSE 0 END) AS terminated_count,
    SUM(CASE WHEN pi.state = 6 THEN 1 ELSE 0 END) AS failed_count
  FROM process_instance AS pi
  WHERE pi.process_definition_key IN (SELECT "key" FROM filtered_definitions)
  AND pi.process_type not in (2, 4) -- except SubProcess and MultiInstance
  GROUP BY pi.process_definition_key
),
incident_instance_counts AS (
  SELECT
    pi.process_definition_key,
    COUNT(DISTINCT pi.key) AS with_incident_count
  FROM process_instance AS pi
  INNER JOIN incident AS i ON i.process_instance_key = pi.key
  WHERE pi.process_definition_key IN (SELECT "key" FROM filtered_definitions)
    AND pi.process_type NOT IN (2, 4) -- except SubProcess and MultiInstance
    AND i.resolved_at IS NULL
  GROUP BY pi.process_definition_key
)
SELECT
  fd."key",
  fd.version,
  fd.bpmn_process_id,
  fd.bpmn_process_name,
  COALESCE(ic.total_instances, 0) AS total_instances,
  COALESCE(ic.active_count, 0) AS active_count,
  COALESCE(ic.completed_count, 0) AS completed_count,
  COALESCE(ic.terminated_count, 0) AS terminated_count,
  COALESCE(ic.failed_count, 0) AS failed_count,
  COALESCE(iic.with_incident_count, 0) AS with_incident_count,
  COUNT(*) OVER() AS total_count
FROM filtered_definitions AS fd
LEFT JOIN instance_counts AS ic ON fd."key" = ic.process_definition_key
LEFT JOIN incident_instance_counts AS iic ON fd."key" = iic.process_definition_key
ORDER BY
  -- workaround for sqlc - sort parameter handling
  CASE CAST(?3 AS TEXT) WHEN 'name_asc' THEN fd.bpmn_process_name END ASC,
  CASE CAST(?3 AS TEXT) WHEN 'name_desc' THEN fd.bpmn_process_name END DESC,
  CASE CAST(?3 AS TEXT) WHEN 'bpmnProcessId_asc' THEN fd.bpmn_process_id END ASC,
  CASE CAST(?3 AS TEXT) WHEN 'bpmnProcessId_desc' THEN fd.bpmn_process_id END DESC,
  CASE CAST(?3 AS TEXT) WHEN 'version_asc' THEN fd.version END ASC,
  CASE CAST(?3 AS TEXT) WHEN 'version_desc' THEN fd.version END DESC,
  CASE CAST(?3 AS TEXT) WHEN 'instanceCount_asc' THEN COALESCE(ic.total_instances, 0) END ASC,
  CASE CAST(?3 AS TEXT) WHEN 'instanceCount_desc' THEN COALESCE(ic.total_instances, 0) END DESC,
  CASE CAST(?3 AS TEXT) WHEN 'incidentCount_asc' THEN COALESCE(iic.with_incident_count, 0) END ASC,
  CASE CAST(?3 AS TEXT) WHEN 'incidentCount_desc' THEN COALESCE(iic.with_incident_count, 0) END DESC,
  fd."key" DESC
LIMIT @limit
OFFSET @offset;

-- name: ListProcessDefinitionVersions :many
-- Lists the versions of process definitions, ordered by process id and
-- version, as a deployment observes them. bpmn_process_id restricts the
-- answer to one process (NULL lists every process), and so does
-- definition_key, to the process of the definition with that key (NULL
-- does not restrict it); latest_data (1/0) includes the BPMN bytes of the
-- latest version of every listed process; latest_and_tagged_only (1/0) keeps
-- only the latest version of every process and the versions carrying a
-- version tag.
SELECT
    d."key",
    d.version,
    d.bpmn_process_id,
    d.bpmn_checksum,
    d.version_tag,
    d.archived_at,
    CASE WHEN @latest_data <> 0 AND d.version = latest.version THEN d.bpmn_data ELSE '' END AS bpmn_data
FROM
    process_definition AS d
    INNER JOIN (
        SELECT
            bpmn_process_id,
            MAX(version) AS version
        FROM
            process_definition
        WHERE
            (sqlc.narg('bpmn_process_id') IS NULL OR bpmn_process_id = sqlc.narg('bpmn_process_id'))
            AND (sqlc.narg('definition_key') IS NULL OR bpmn_process_id = (
                SELECT p.bpmn_process_id FROM process_definition AS p WHERE p."key" = sqlc.narg('definition_key')
            ))
        GROUP BY
            bpmn_process_id
    ) AS latest ON latest.bpmn_process_id = d.bpmn_process_id
WHERE
    (sqlc.narg('bpmn_process_id') IS NULL OR d.bpmn_process_id = sqlc.narg('bpmn_process_id'))
    AND (sqlc.narg('definition_key') IS NULL OR d.bpmn_process_id = (
        SELECT p.bpmn_process_id FROM process_definition AS p WHERE p."key" = sqlc.narg('definition_key')
    ))
    AND (@latest_and_tagged_only = 0 OR d.version_tag <> '' OR d.version = latest.version)
ORDER BY
    d.bpmn_process_id ASC,
    d.version ASC;

-- name: HasProcessInstancesOfDefinition :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            process_instance
        WHERE
            process_definition_key = @key);

-- name: UpdateProcessDefinitionArchivedAt :exec
-- Marks the process definition archived at archived_at (unix millis), or takes
-- the mark back with NULL.
UPDATE process_definition
SET archived_at = @archived_at
WHERE key = @key;

-- name: DeleteProcessDefinition :exec
-- The foreign keys refuse the delete while an instance, a timer or a message
-- subscription of the definition is left.
DELETE FROM process_definition
WHERE key = @key;

-- name: SaveProcessDefinitionDeletion :exec
-- Records the deletion of the process definition; a deletion recorded already
-- keeps its moment.
INSERT INTO process_definition_deletion(key, deleted_at)
    VALUES (@key, @deleted_at)
ON CONFLICT (key)
    DO NOTHING;

-- name: DeleteProcessDefinitionDeletion :exec
-- Forgets the deletion of the process definition, before a definition put back
-- or imported by a restore is stored under its key again, which the trigger
-- process_definition_not_deleted refuses otherwise.
DELETE FROM process_definition_deletion
WHERE key = @key;

-- name: IsProcessDefinitionDeleted :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            process_definition_deletion
        WHERE
            key = @key);
