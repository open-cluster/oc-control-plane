package agent

import _ "embed"

//go:embed prompts/chat.md
var ChatInstructions string

//go:embed prompts/openui-v1.txt
var openUIInstructions string

//go:embed prompts/title.md
var TitleInstructions string

//go:embed prompts/investigation.md
var InvestigationInstructions string

//go:embed prompts/conclusion.md
var ConclusionInstructions string

//go:embed prompts/postmortem.md
var PostmortemInstructions string
