package execution

import (
	"sync"

	"github.com/google/uuid"
)

// Live holds only the visible text of active Chat attempts in this process.
// The durable execution snapshot remains authoritative for access and completion.
type Live struct {
	mu      sync.Mutex
	replies map[[3]uuid.UUID]*liveReply
}

type liveReply struct {
	call    string
	text    string
	changed chan struct{}
}

// Begin registers a leased attempt. Only the durable lease can select its text.
// The publisher supplies the accumulated text, which only grows within each call ID.
func (l *Live) Begin(org, id, lease uuid.UUID) (publish func(string, string), end func()) {
	if l == nil {
		return nil, func() {}
	}
	key := [3]uuid.UUID{org, id, lease}
	reply := &liveReply{changed: make(chan struct{})}
	l.mu.Lock()
	if l.replies == nil {
		l.replies = make(map[[3]uuid.UUID]*liveReply)
	}
	if prior := l.replies[key]; prior != nil {
		close(prior.changed)
	}
	l.replies[key] = reply
	l.mu.Unlock()
	return func(call, text string) {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.replies[key] != reply || (reply.call == call && reply.text == text) {
				return
			}
			reply.call, reply.text = call, text
			close(reply.changed)
			reply.changed = make(chan struct{})
		}, func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.replies[key] == reply {
				delete(l.replies, key)
				close(reply.changed)
			}
		}
}

// Apply adds live text only to an authorized snapshot of the same running lease.
// The channel signals replacement, growth or removal without replaying events.
func (l *Live) Apply(org uuid.UUID, snapshot Snapshot) (Snapshot, <-chan struct{}) {
	if l == nil || snapshot.Status != Running || snapshot.LeaseToken == uuid.Nil {
		return snapshot, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	reply := l.replies[[3]uuid.UUID{org, snapshot.ExecutionID, snapshot.LeaseToken}]
	if reply == nil {
		return snapshot, nil
	}
	snapshot.DraftID, snapshot.DraftText = reply.call, reply.text
	return snapshot, reply.changed
}
