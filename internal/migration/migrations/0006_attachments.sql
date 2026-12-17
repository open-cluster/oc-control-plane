CREATE TABLE attachment (
    org_id uuid NOT NULL REFERENCES organization(org_id),
    attachment_id uuid NOT NULL,
    uploader_id uuid NOT NULL,
    filename text NOT NULL,
    media_type text NOT NULL,
    size_bytes bigint NOT NULL CHECK (size_bytes > 0),
    content bytea,
    storage_location text NOT NULL DEFAULT '',
    ready boolean NOT NULL DEFAULT false,
    expires_at timestamptz DEFAULT now() + interval '24 hours',
    conversation_id uuid,
    message_sequence bigint,
    position integer,
    CHECK ((storage_location = '' AND content IS NOT NULL AND octet_length(content) = size_bytes AND ready)
        OR (storage_location <> '' AND content IS NULL)),
    PRIMARY KEY (org_id, attachment_id),
    FOREIGN KEY (org_id, conversation_id, message_sequence)
        REFERENCES conversation_message(org_id, conversation_id, sequence),
    UNIQUE (org_id, conversation_id, message_sequence, position),
    CHECK ((conversation_id IS NULL AND message_sequence IS NULL AND position IS NULL AND expires_at IS NOT NULL)
        OR (conversation_id IS NOT NULL AND message_sequence IS NOT NULL AND position IS NOT NULL AND ready))
);

CREATE INDEX attachment_expiry ON attachment (expires_at, org_id, attachment_id) WHERE expires_at IS NOT NULL;
CREATE INDEX attachment_staged ON attachment (org_id, uploader_id) WHERE conversation_id IS NULL;
