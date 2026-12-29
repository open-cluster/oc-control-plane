-- name: CreateProject :exec
INSERT INTO project (org_id, project_id, owner_id, name, description, updated_at)
VALUES (sqlc.arg(org_id), sqlc.arg(project_id), sqlc.arg(owner_id)::uuid, sqlc.arg(name), sqlc.arg(description), now());

-- name: ListProjects :many
SELECT p.project_id, p.name, p.description, p.created_at,
       (pref.user_id IS NOT NULL)::boolean AS pinned,
       coalesce(p.owner_id = sqlc.arg(user_id)::uuid, false)::boolean AS owned
FROM project p
LEFT JOIN project_preference pref ON pref.org_id = p.org_id AND pref.project_id = p.project_id AND pref.user_id = sqlc.arg(user_id)
LEFT JOIN project_member m ON m.org_id = p.org_id AND m.project_id = p.project_id AND m.user_id = sqlc.arg(user_id)
WHERE p.org_id = sqlc.arg(org_id)
  AND (sqlc.arg(admin)::boolean OR p.owner_id = sqlc.arg(user_id) OR m.user_id IS NOT NULL)
  AND (sqlc.narg(pinned)::boolean IS NULL OR (pref.user_id IS NOT NULL) = sqlc.narg(pinned))
  AND (sqlc.narg(after_time)::timestamptz IS NULL OR (p.created_at, p.project_id) < (sqlc.narg(after_time), sqlc.narg(after_id)::uuid))
ORDER BY p.created_at DESC, p.project_id DESC
LIMIT sqlc.arg(page_size);

-- name: ReadProject :one
SELECT p.project_id, p.name, p.description, p.created_at,
       (pref.user_id IS NOT NULL)::boolean AS pinned,
       coalesce(p.owner_id = sqlc.arg(user_id)::uuid, false)::boolean AS owned
FROM project p
LEFT JOIN project_preference pref ON pref.org_id = p.org_id AND pref.project_id = p.project_id AND pref.user_id = sqlc.arg(user_id)
LEFT JOIN project_member m ON m.org_id = p.org_id AND m.project_id = p.project_id AND m.user_id = sqlc.arg(user_id)
WHERE p.org_id = sqlc.arg(org_id) AND p.project_id = sqlc.arg(project_id)
  AND (sqlc.arg(admin)::boolean OR p.owner_id = sqlc.arg(user_id) OR m.user_id IS NOT NULL);

-- name: PinProject :exec
INSERT INTO project_preference (org_id, user_id, project_id)
VALUES (sqlc.arg(org_id), sqlc.arg(user_id), sqlc.arg(project_id))
ON CONFLICT DO NOTHING;

-- name: UnpinProject :exec
DELETE FROM project_preference
WHERE org_id = sqlc.arg(org_id) AND user_id = sqlc.arg(user_id) AND project_id = sqlc.arg(project_id);

-- name: UpdateProject :exec
UPDATE project SET name = coalesce(sqlc.narg(name), name), description = coalesce(sqlc.narg(description), description),
    updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND project_id = sqlc.arg(project_id);

-- name: DeleteProject :exec
DELETE FROM project WHERE org_id = sqlc.arg(org_id) AND project_id = sqlc.arg(project_id);

-- name: ProjectMembers :many
SELECT u.user_id, u.display_name, om.created_at, coalesce(p.owner_id = u.user_id, false)::boolean AS owner
FROM organization_membership om
JOIN app_user u ON u.user_id = om.user_id AND u.disabled_at IS NULL
JOIN project p ON p.org_id = om.org_id AND p.project_id = sqlc.arg(project_id)
LEFT JOIN project_member m ON m.org_id = om.org_id AND m.project_id = p.project_id AND m.user_id = om.user_id
WHERE om.org_id = sqlc.arg(org_id)
  AND CASE WHEN sqlc.arg(eligible)::boolean THEN
        p.owner_id IS DISTINCT FROM om.user_id AND m.user_id IS NULL
        AND (strpos(lower(u.display_name), lower(sqlc.arg(search)::text)) > 0
             OR u.user_id::text = lower(sqlc.arg(search)::text))
      ELSE p.owner_id = om.user_id OR m.user_id IS NOT NULL END
  AND (sqlc.narg(after_time)::timestamptz IS NULL OR (om.created_at, om.user_id) > (sqlc.narg(after_time), sqlc.narg(after_id)::uuid))
ORDER BY om.created_at, om.user_id
LIMIT sqlc.arg(page_size);

-- name: AddProjectMember :exec
INSERT INTO project_member (org_id, project_id, user_id)
SELECT p.org_id, p.project_id, sqlc.arg(user_id)::uuid FROM project p
WHERE p.org_id = sqlc.arg(org_id) AND p.project_id = sqlc.arg(project_id)
  AND owner_id IS DISTINCT FROM sqlc.arg(user_id)
ON CONFLICT DO NOTHING;

-- name: RemoveProjectMember :exec
DELETE FROM project_member
WHERE org_id = sqlc.arg(org_id) AND project_id = sqlc.arg(project_id) AND user_id = sqlc.arg(user_id);
