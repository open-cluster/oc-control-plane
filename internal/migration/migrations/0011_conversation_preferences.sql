CREATE TABLE conversation_preference (
    org_id uuid NOT NULL,
    user_id uuid NOT NULL,
    conversation_id uuid NOT NULL,
    pinned boolean NOT NULL DEFAULT false,
    archived boolean NOT NULL DEFAULT false,
    PRIMARY KEY (org_id, user_id, conversation_id),
    FOREIGN KEY (org_id, user_id) REFERENCES organization_membership (org_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, conversation_id) REFERENCES conversation (org_id, conversation_id) ON DELETE CASCADE
);
