package execution

import "time"

// Claims retain the policy selected at first start. Chat follows the pinned
// UnifiedAgent default. Investigations can use an hour of minute-long rounds.
const (
	ChatAllowance           = 30 * time.Minute
	InvestigationAllowance  = time.Hour
	ChatIterations          = 20
	InvestigationIterations = 60
)
