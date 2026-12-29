-- name: MembershipOf :one
SELECT membership.org_id, organization.display_name,
       membership.role
  FROM organization_membership membership
  JOIN organization ON organization.org_id = membership.org_id
 WHERE membership.user_id = sqlc.arg(user_id);

-- name: ListMembers :many
SELECT membership.user_id, person.email, person.display_name,
       membership.role, person.disabled_at, membership.created_at
  FROM organization_membership membership
  JOIN app_user person ON person.user_id = membership.user_id
 WHERE membership.org_id = sqlc.arg(org_id)
   AND (sqlc.narg(after_time)::TIMESTAMPTZ IS NULL
        OR (membership.created_at, membership.user_id) > (sqlc.narg(after_time)::TIMESTAMPTZ, sqlc.narg(after_id)::UUID))
 ORDER BY membership.created_at, membership.user_id
 LIMIT sqlc.arg(page_size);

-- name: LockMembershipRole :one
SELECT role FROM organization_membership
 WHERE org_id = sqlc.arg(org_id) AND user_id = sqlc.arg(user_id) FOR UPDATE;

-- name: SetMembershipRole :exec
UPDATE organization_membership
   SET role = sqlc.arg(role)
 WHERE org_id = sqlc.arg(org_id) AND user_id = sqlc.arg(user_id);

-- name: ReadMember :one
SELECT membership.user_id, person.email,
       person.display_name, membership.role, person.disabled_at,
       membership.created_at
  FROM organization_membership membership
  JOIN app_user person ON person.user_id = membership.user_id
 WHERE membership.user_id = sqlc.arg(user_id) AND membership.org_id = sqlc.arg(org_id);

-- name: RemoveMembership :exec
DELETE FROM organization_membership WHERE org_id = sqlc.arg(org_id) AND user_id = sqlc.arg(user_id);

-- name: LockOrganizationForMembershipChange :one
SELECT 1 FROM organization WHERE org_id = sqlc.arg(org_id) FOR NO KEY UPDATE;

-- name: OtherAdminExists :one
SELECT EXISTS (
    SELECT 1 FROM organization_membership
    WHERE org_id = sqlc.arg(org_id) AND role = sqlc.arg(role) AND user_id <> sqlc.arg(user_id)
);

-- name: LockLocalBootstrap :exec
LOCK TABLE app_user IN SHARE ROW EXCLUSIVE MODE;

-- name: LocalBootstrapInitialized :one
SELECT
EXISTS (SELECT 1 FROM app_user) OR EXISTS (SELECT 1 FROM organization);

-- name: CreateLocalUser :one
INSERT INTO app_user (issuer, subject, email, display_name)
VALUES (sqlc.arg(issuer), sqlc.arg(email), sqlc.arg(email), sqlc.arg(display_name))
RETURNING *;

-- name: CreateInitialOrganization :one
INSERT INTO organization (display_name)
VALUES (sqlc.arg(display_name)) RETURNING org_id;

-- name: CreateOrganizationMembership :one
INSERT INTO organization_membership (org_id, user_id, role)
VALUES (sqlc.arg(org_id), sqlc.arg(user_id), sqlc.arg(role))
RETURNING user_id, role, created_at;

-- name: StoreLocalPassword :exec
INSERT INTO local_password (user_id, password_hash) VALUES (sqlc.arg(user_id), sqlc.arg(password_hash));

-- name: LocalIdentityByEmail :one
SELECT sqlc.embed(person), credential.password_hash
FROM app_user person
  JOIN local_password credential ON credential.user_id = person.user_id
  JOIN organization_membership membership ON membership.user_id = person.user_id
 WHERE person.issuer = sqlc.arg(issuer) AND lower(person.email) = lower(sqlc.arg(email));

-- name: RehashLocalPassword :exec
UPDATE local_password SET password_hash = sqlc.arg(replacement)::text, changed_at = now()
 WHERE local_password.user_id = sqlc.arg(user_id)::uuid AND password_hash = sqlc.arg(previous)::text
   AND EXISTS (SELECT 1 FROM organization_membership membership WHERE membership.user_id = sqlc.arg(user_id)::uuid);

-- name: LocalPasswordHash :one
SELECT password_hash FROM local_password c JOIN app_user u USING (user_id)
WHERE u.user_id = sqlc.arg(user_id) AND u.issuer = sqlc.arg(issuer) AND u.disabled_at IS NULL;

-- name: ReplaceLocalPassword :execrows
UPDATE local_password SET password_hash = sqlc.arg(replacement)::text, changed_at = now()
WHERE local_password.user_id = sqlc.arg(user_id)::uuid AND (sqlc.narg(previous)::text IS NULL OR password_hash = sqlc.narg(previous))
AND EXISTS (SELECT 1 FROM app_user person WHERE person.user_id = sqlc.arg(user_id)::uuid AND person.issuer = sqlc.arg(issuer) AND person.disabled_at IS NULL);

-- name: DeleteUserSessions :exec
DELETE FROM session WHERE user_id = sqlc.arg(user_id);

-- name: ExpireDeploymentSignIns :exec
DELETE FROM oidc_sign_in_flow WHERE expires_at<=now();

-- name: CreateDeploymentSignIn :exec
INSERT INTO oidc_sign_in_flow
(state_digest, code_verifier, nonce, return_to, expires_at)
VALUES (sqlc.arg(state_digest),sqlc.narg(code_verifier),sqlc.narg(nonce),sqlc.arg(return_to),sqlc.arg(expires_at));

-- name: RedeemDeploymentSignIn :one
DELETE FROM oidc_sign_in_flow
WHERE state_digest=sqlc.arg(state_digest) AND expires_at>now()
RETURNING code_verifier,nonce,return_to,expires_at;

-- name: UpdateOIDCIdentity :one
UPDATE app_user person SET email=sqlc.arg(email),display_name=sqlc.arg(display_name)
WHERE issuer=sqlc.arg(issuer) AND subject=sqlc.arg(subject)
  AND EXISTS (SELECT 1 FROM organization_membership membership
              WHERE membership.user_id=person.user_id)
RETURNING person.*;
