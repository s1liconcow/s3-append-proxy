package appendwal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"go.etcd.io/raft/v3"
)

func TestReceiptRetryKeepsFullIntent(t *testing.T) {
	const payload = "raft entries"
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := calls.Add(1)
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != payload || r.URL.Path != "/v1/objects/log" ||
			r.Header.Get("Idempotency-Key") != "record" || r.Header.Get("Append-Offset") != "41" {
			t.Errorf("changed append intent on attempt %d", attempt)
		}
		if attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, `{"receipt":{"request_id":"record","offset":41,"length":%d,"total_length":%d,"generation":7},"replayed":true}`, len(payload), 41+len(payload))
	}))
	defer s.Close()
	c, err := newClient(s.URL, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.append(t.Context(), "log", "record", 41, 7, []byte(payload)); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("got %d append attempts", calls.Load())
	}
}

func TestReplayFullPageAndFenceNextPage(t *testing.T) {
	var page bytes.Buffer
	for i := range perPage {
		if err := json.NewEncoder(&page).Encode(frame{Version: 1, Seq: uint64(i), Writer: "first", Kind: "claim"}); err != nil {
			t.Fatal(err)
		}
	}
	first := "/v1/objects/etcd/v1/test/pages/0000000000000000"
	next := "/v1/objects/etcd/v1/test/pages/0000000000000001"
	var tail atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && r.URL.Path == first:
			w.Header().Set("Content-Length", strconv.Itoa(page.Len()))
			w.Write(page.Bytes())
		case r.Method == "HEAD" && r.URL.Path == next:
			if tail.Load() == 0 {
				w.WriteHeader(404)
				return
			}
			w.Header().Set("Content-Length", strconv.FormatInt(tail.Load(), 10))
		case r.Method == "POST" && r.URL.Path == next:
			b, err := io.ReadAll(r.Body)
			if err != nil || r.Header.Get("Append-Offset") != "0" {
				t.Error("invalid rollover append")
			}
			var f frame
			if err := json.Unmarshal(b, &f); err != nil || f.Kind != "claim" || f.Seq != perPage {
				t.Error("invalid rollover claim")
			}
			tail.Store(int64(len(b)))
			w.WriteHeader(201)
			fmt.Fprintf(w, `{"receipt":{"request_id":%q,"offset":0,"length":%d,"total_length":%d,"generation":1},"replayed":false}`, r.Header.Get("Idempotency-Key"), len(b), len(b))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer s.Close()
	j, err := Open(context.Background(), s.URL, "", "test", t.TempDir(), false, true)
	if err != nil {
		t.Fatal(err)
	}
	read := raft.Ready{ReadStates: []raft.ReadState{{Index: 1}}}
	if err := j.Persist(read, nil); err != nil {
		t.Fatal(err)
	}
	tail.Add(1) // A second writer committed a claim on the new page.
	if err := j.Persist(read, nil); err == nil {
		t.Fatal("displaced writer released a ReadIndex")
	}
}
