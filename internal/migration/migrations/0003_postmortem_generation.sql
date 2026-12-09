CREATE TABLE postmortem_generation (
    org_id uuid NOT NULL REFERENCES organization(org_id),
    incident_id uuid NOT NULL REFERENCES incident(incident_id) ON DELETE CASCADE,
    operation_id uuid NOT NULL,
    user_id uuid NOT NULL REFERENCES app_user(user_id),
    session_id uuid NOT NULL,
    source_address text NOT NULL,
    request_id text NOT NULL,
    expected_revision integer NOT NULL,
    expected_status text NOT NULL,
    human_input jsonb NOT NULL,
    input_digest bytea NOT NULL,
    job_id bigint,
    outcome text NOT NULL DEFAULT '',
    revision integer NOT NULL DEFAULT 0,
    error_message text NOT NULL DEFAULT '',
    PRIMARY KEY (org_id, incident_id, operation_id)
);
