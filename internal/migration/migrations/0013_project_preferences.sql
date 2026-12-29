CREATE TABLE project_preference (
    org_id uuid NOT NULL,
    user_id uuid NOT NULL,
    project_id uuid NOT NULL,
    PRIMARY KEY (org_id, user_id, project_id),
    FOREIGN KEY (org_id, user_id) REFERENCES organization_membership (org_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, project_id) REFERENCES project (org_id, project_id) ON DELETE CASCADE
);
