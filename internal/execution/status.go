package execution

// Status is the durable lifecycle of a Chat or Investigation execution.
type Status string

const (
	Queued     Status = "queued"
	Running    Status = "running"
	NeedsInput Status = "needs_input"
	Completed  Status = "completed"
	Failed     Status = "failed"
	Cancelled  Status = "cancelled"
)
