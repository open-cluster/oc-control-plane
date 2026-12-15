package sse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"time"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

const (
	pollInterval = 500 * time.Millisecond
	heartbeat    = 15 * time.Second
	writeTimeout = 10 * time.Second
	readTimeout  = 15 * time.Second
	streamLimit  = 31 * time.Minute
	authInterval = 30 * time.Second
	authTimeout  = 5 * time.Second
)

// Stream writes changes from authorized execution snapshots. Its request context never owns the execution.
func Stream(writer http.ResponseWriter, request *http.Request, shutdown context.Context,
	resolve func(*http.Request) (authz.Principal, error), permission authz.Permission, allowDeltas bool, live *execution.Live,
	read func(context.Context) (execution.Snapshot, error), fail func(http.ResponseWriter, *http.Request, error),
) {
	incremental := allowDeltas && request.URL.RawQuery == "format=delta"
	if request.URL.RawQuery != "" && !incremental {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprintln(writer, `{"error":"snapshot streams do not accept query parameters"}`)
		return
	}
	if resolve == nil {
		http.Error(writer, "stream unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), streamLimit)
	defer cancel()
	if shutdown != nil {
		stop := context.AfterFunc(shutdown, cancel)
		defer stop()
		if shutdown.Err() != nil {
			return
		}
	}
	request = request.WithContext(ctx)
	original := authz.MustPrincipal(ctx)
	nextAuth := time.Now().Add(authInterval)
	stillAuthorized := func() bool {
		if ctx.Err() != nil {
			return false
		}
		now := time.Now()
		if now.Before(nextAuth) {
			return true
		}
		check, stop := context.WithTimeout(ctx, authTimeout)
		defer stop()
		current, err := resolve(request.WithContext(check))
		nextAuth = now.Add(authInterval)
		return err == nil && check.Err() == nil && current.UserID() == original.UserID() &&
			current.SessionID() == original.SessionID() && current.Organization() == original.Organization() &&
			current.HavePermission(permission)
	}
	controller := http.NewResponseController(writer)
	var last *execution.Snapshot
	var lastWrite time.Time
	defer func() {
		if last != nil {
			// net/http still needs a deadline for the closing chunk after an idle stream.
			_ = controller.SetWriteDeadline(time.Now().Add(writeTimeout))
		}
	}()
	var durable execution.Snapshot
	var nextRead time.Time
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	for stillAuthorized() {
		refreshed := !time.Now().Before(nextRead)
		if refreshed {
			readCtx, stop := context.WithTimeout(ctx, readTimeout)
			current, err := read(readCtx)
			stop()
			if err != nil {
				if last == nil && ctx.Err() == nil {
					fail(writer, request, err)
				}
				return
			}
			durable = current
			nextRead = time.Now().Add(pollInterval)
		}
		snapshot, liveChanged := live.Apply(original.Organization(), durable)
		// Read the committed state before clearing text from an ended local attempt.
		if !refreshed && liveChanged == nil && last != nil && last.DraftID != "" && snapshot.Status == execution.Running {
			nextRead = time.Time{}
			continue
		}
		if !stillAuthorized() {
			return
		}
		var err error
		changed := last == nil || !reflect.DeepEqual(*last, snapshot)
		if changed || time.Since(lastWrite) >= heartbeat {
			if err := controller.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
				if last == nil {
					http.Error(writer, "stream unavailable", http.StatusInternalServerError)
				}
				return
			}
			if last == nil {
				writer.Header().Set("Content-Type", "text/event-stream")
				writer.Header().Set("Cache-Control", "no-store, no-transform")
				writer.Header().Set("X-Accel-Buffering", "no")
			}
			if changed {
				name, payload := "snapshot", any(snapshot)
				if incremental && last != nil {
					if suffix := draftSuffix(*last, snapshot); suffix != "" {
						name = "text-delta"
						payload = struct {
							ExecutionID string `json:"executionId"`
							Text        string `json:"text"`
						}{ExecutionID: snapshot.ExecutionID.String(), Text: suffix}
					}
				}
				body, encodeErr := json.Marshal(payload)
				if encodeErr != nil || !stillAuthorized() {
					return
				}
				_, err = fmt.Fprintf(writer, "event: %s\ndata: %s\n\n", name, body)
				last = &snapshot
			} else {
				_, err = fmt.Fprint(writer, ": keep-alive\n\n")
			}
			if err != nil || controller.Flush() != nil || snapshot.Terminal() {
				return
			}
			lastWrite = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			nextRead = time.Time{}
		case <-liveChanged:
		}
	}
}

func draftSuffix(previous, current execution.Snapshot) string {
	if current.DraftID == "" || current.Terminal() {
		return ""
	}
	suffix, appended := strings.CutPrefix(current.DraftText, previous.DraftText)
	if !appended || suffix == "" {
		return ""
	}
	previous.DraftText = current.DraftText
	if !reflect.DeepEqual(previous, current) {
		return ""
	}
	return suffix
}
