package sse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"time"

	"github.com/google/uuid"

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
	presentation := request.Header.Get("X-OpenCluster-Presentation")
	values, err := url.ParseQuery(request.URL.RawQuery)
	if allowDeltas && len(values["presentation"]) == 1 && values.Get("presentation") == execution.OpenUIFormat {
		presentation = execution.OpenUIFormat
		values.Del("presentation")
	}
	incremental := allowDeltas && len(values["format"]) == 1 && values.Get("format") == "delta"
	if incremental {
		values.Del("format")
	}
	if err != nil || len(values) != 0 {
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
	refresh := true
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	for stillAuthorized() {
		if refresh {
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
			refresh = false
		}
		snapshot, liveChanged := live.Apply(original.Organization(), durable)
		snapshot = snapshot.ForReader(presentation)
		// A durable read can race publication and projection cleanup. Keep the last
		// preview while the durable snapshot still authorizes that running lease.
		if liveChanged == nil && last != nil && snapshot.Status == execution.Running &&
			snapshot.LeaseToken != uuid.Nil && snapshot.LeaseToken == last.LeaseToken {
			snapshot.DraftID, snapshot.DraftText = last.DraftID, last.DraftText
			snapshot.ContentFormat = last.ContentFormat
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
		if !incremental {
			liveChanged = nil
		}
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			refresh = true
		case <-liveChanged:
		}
	}
}

func draftSuffix(previous, current execution.Snapshot) string {
	offset := len(previous.DraftText)
	// A legacy notice can be replaced by an explicit plain reply within the same model call.
	if previous.DraftText == execution.PresentationNotice || current.DraftID == "" || current.Terminal() || len(current.DraftText) <= offset {
		return ""
	}
	previous.DraftText = current.DraftText
	if !reflect.DeepEqual(previous, current) {
		return ""
	}
	// The live producer only appends sanitized text within one model call.
	return current.DraftText[offset:]
}
