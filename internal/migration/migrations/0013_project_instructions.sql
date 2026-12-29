ALTER TABLE project ADD COLUMN instructions text NOT NULL DEFAULT ''
    CHECK (char_length(instructions) <= 1024);
