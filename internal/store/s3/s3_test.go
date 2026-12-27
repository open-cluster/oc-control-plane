package s3

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestPrivateObject(t *testing.T) {
	t.Setenv("AWS_REGION", "auto")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	org, id := uuid.New(), uuid.New()
	path := "/private/" + org.String() + "/" + id.String()
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") ||
			r.Header.Get("X-Amz-Acl") != "" || r.URL.Path != path {
			t.Error("expected signed request to private bucket without ACL override")
		}
		if r.Method == "GET" {
			_, _ = w.Write([]byte("hello"))
		}
	}))
	defer endpoint.Close()
	store, err := New(t.Context(), "private", endpoint.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(t.Context(), org, id, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	data, err := store.Get(t.Context(), org, id, 5, false)
	if err != nil || !bytes.Equal(data, []byte("hello")) {
		t.Fatalf("read %q: %v", data, err)
	}
	if _, err = store.Get(t.Context(), org, id, 4, false); err == nil {
		t.Fatal("accepted more bytes than recorded")
	}
	if err = store.Delete(t.Context(), org, id); err != nil {
		t.Fatal(err)
	}
}

func TestAttachmentEndpoint(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ENDPOINT_URL_S3", "http://other.invalid")
	store, err := New(t.Context(), "private", "")
	if err != nil {
		t.Fatal(err)
	}
	if store.client.Options().BaseEndpoint != nil {
		t.Fatal("ambient AWS endpoint changed the stored attachment location")
	}
}
