ALTER TABLE agent_execution ADD COLUMN reply_format text NOT NULL DEFAULT ''
    CHECK (reply_format IN ('', 'openui-v1') AND (reply_format = '' OR conversation_id IS NOT NULL));
ALTER TABLE conversation_message ADD COLUMN openui_lang text;
