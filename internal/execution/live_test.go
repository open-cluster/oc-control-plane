package execution

import (
	"testing"

	"github.com/google/uuid"
)

func TestLiveTextIsLocalToCurrentAuthorizedAttempt(t *testing.T) {
	org, id, lease := uuid.New(), uuid.New(), uuid.New()
	live := &Live{}
	publish, end := live.Begin(org, id, lease)
	defer end()
	base := Snapshot{ExecutionID: id, Status: Running, LeaseToken: lease}
	_, changed := live.Apply(org, base)
	publish("call-1", "first")
	select {
	case <-changed:
	default:
		t.Fatal("text did not wake the subscriber")
	}
	first, changed := live.Apply(org, base)
	if first.DraftText != "first" || first.DraftID != "call-1" {
		t.Fatalf("first snapshot: %+v", first)
	}
	publish("call-2", "first and more")
	select {
	case <-changed:
	default:
		t.Fatal("model call reset did not wake the subscriber")
	}
	second, _ := live.Apply(org, base)
	if second.DraftID != "call-2" || second.DraftText != "first and more" {
		t.Fatalf("replacement: %+v", second)
	}
	for _, check := range []struct {
		org      uuid.UUID
		snapshot Snapshot
	}{
		{uuid.New(), base},
		{org, Snapshot{ExecutionID: id, Status: Running}},
		{org, Snapshot{ExecutionID: id, Status: Cancelled, LeaseToken: lease}},
		{org, Snapshot{ExecutionID: id, Status: Running, LeaseToken: uuid.New()}},
	} {
		result, changed := live.Apply(check.org, check.snapshot)
		if result.DraftText != "" || changed != nil {
			t.Fatalf("unauthorized live state: %+v", result)
		}
	}
	nextLease := uuid.New()
	next, done := live.Begin(org, id, nextLease)
	defer done()
	next("new", "current")
	publish("stale", "stale")
	end()
	base.LeaseToken = nextLease
	current, changed := live.Apply(org, base)
	if current.DraftText != "current" {
		t.Fatalf("stale publisher replaced current text: %+v", current)
	}
	done()
	select {
	case <-changed:
	default:
		t.Fatal("ending an attempt did not wake the subscriber")
	}
	if final, wait := live.Apply(org, base); final.DraftText != "" || wait != nil {
		t.Fatalf("ended attempt retained text: %+v", final)
	}
}

func TestLateAttemptCannotDisplaceCurrentLiveText(t *testing.T) {
	org, id, currentLease := uuid.New(), uuid.New(), uuid.New()
	live := &Live{}
	publish, end := live.Begin(org, id, currentLease)
	defer end()
	publish("current", "first")

	base := Snapshot{ExecutionID: id, Status: Running, LeaseToken: currentLease}
	_, changed := live.Apply(org, base)
	stale, finishStale := live.Begin(org, id, uuid.New())
	stale("superseded", "do not show")
	finishStale()
	publish("current", "first and more")

	select {
	case <-changed:
	default:
		t.Fatal("the current attempt did not wake its subscriber")
	}
	snapshot, _ := live.Apply(org, base)
	if snapshot.DraftText != "first and more" {
		t.Fatalf("the current lease lost its text: %q", snapshot.DraftText)
	}
}
