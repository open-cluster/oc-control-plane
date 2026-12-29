CREATE TABLE project (
    org_id uuid NOT NULL REFERENCES organization (org_id),
    project_id uuid NOT NULL,
    owner_id uuid,
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120),
    description text NOT NULL DEFAULT '' CHECK (char_length(description) <= 512),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (org_id, project_id),
    FOREIGN KEY (org_id, owner_id) REFERENCES organization_membership (org_id, user_id)
        ON DELETE SET NULL (owner_id)
);

CREATE TABLE project_member (
    org_id uuid NOT NULL,
    project_id uuid NOT NULL,
    user_id uuid NOT NULL,
    PRIMARY KEY (org_id, project_id, user_id),
    FOREIGN KEY (org_id, project_id) REFERENCES project (org_id, project_id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, user_id) REFERENCES organization_membership (org_id, user_id) ON DELETE CASCADE
);

ALTER TABLE conversation ADD COLUMN project_id uuid,
    ADD CHECK (project_id IS NULL OR source = 'web'),
    ADD FOREIGN KEY (org_id, project_id) REFERENCES project (org_id, project_id)
        ON DELETE SET NULL (project_id);

CREATE INDEX conversation_project_idx ON conversation (org_id, project_id, last_activity_at DESC, conversation_id DESC)
    WHERE project_id IS NOT NULL;
