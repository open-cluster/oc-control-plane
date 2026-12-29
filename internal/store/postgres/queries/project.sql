-- name: CreateProject :exec
INSERT INTO project (org_id, project_id, owner_id, name, description, instructions, updated_at)
VALUES (sqlc.arg(org_id), sqlc.arg(project_id), sqlc.arg(owner_id)::uuid, sqlc.arg(name), sqlc.arg(description), sqlc.arg(instructions), now());

-- name: ListProjects :many
SELECT p.project_id, p.name, p.description, p.created_at,
       coalesce(p.owner_id = sqlc.arg(user_id)::uuid, false)::boolean AS owned
FROM project p
LEFT JOIN project_member m ON m.org_id = p.org_id AND m.project_id = p.project_id AND m.user_id = sqlc.arg(user_id)
WHERE p.org_id = sqlc.arg(org_id)
  AND (sqlc.arg(admin)::boolean OR p.owner_id = sqlc.arg(user_id) OR m.user_id IS NOT NULL)
  AND (sqlc.narg(after_time)::timestamptz IS NULL OR (p.created_at, p.project_id) < (sqlc.narg(after_time), sqlc.narg(after_id)::uuid))
ORDER BY p.created_at DESC, p.project_id DESC
LIMIT sqlc.arg(page_size);

-- name: ReadProject :one
SELECT p.instructions, p.project_id, p.name, p.description, p.created_at,
       coalesce(p.owner_id = sqlc.arg(user_id)::uuid, false)::boolean AS owned
FROM project p
LEFT JOIN project_member m ON m.org_id = p.org_id AND m.project_id = p.project_id AND m.user_id = sqlc.arg(user_id)
WHERE p.org_id = sqlc.arg(org_id) AND p.project_id = sqlc.arg(project_id)
  AND (sqlc.arg(admin)::boolean OR p.owner_id = sqlc.arg(user_id) OR m.user_id IS NOT NULL);

-- name: UpdateProject :exec
UPDATE project SET name = coalesce(sqlc.narg(name), name), description = coalesce(sqlc.narg(description), description),
    instructions = coalesce(sqlc.narg(instructions), instructions), updated_at = now()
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
        AND strpos(lower(u.display_name), lower(sqlc.arg(search)::text)) > 0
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

-- name: ChatProjectInstructions :one
SELECT om.role, p.instructions
FROM conversation_message m
JOIN conversation c USING (org_id, conversation_id)
JOIN project p ON p.org_id = c.org_id AND p.project_id = c.project_id
JOIN organization_membership om ON om.org_id = m.org_id AND om.user_id::text = m.author_id
JOIN app_user u ON u.user_id = om.user_id AND u.disabled_at IS NULL
LEFT JOIN project_member pm ON pm.org_id = p.org_id AND pm.project_id = p.project_id AND pm.user_id = om.user_id
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND m.sequence = sqlc.arg(message_sequence) AND m.role = sqlc.arg(user_role)
  AND c.source = 'web' AND c.deleted_at IS NULL
  AND (om.role = sqlc.arg(admin_role) OR p.owner_id = om.user_id OR pm.user_id IS NOT NULL);
