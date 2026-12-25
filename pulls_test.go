package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPulls(t *testing.T) {
	const pr = `{"number":3,"title":"t","state":"closed","draft":false,"html_url":"https://example.com/o/r/pull/3",
"user":null,"head":{"ref":"f","sha":"aa","user":{"login":"o"},"repo":null},
"base":{"ref":"main","sha":"bb","user":{"login":"o"},"repo":{"id":1,"full_name":"o/r"}},
"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-02T00:00:00Z","closed_at":"2026-01-02T00:00:00Z",
"merged_at":"2026-01-02T00:00:00Z","merge_commit_sha":"cc"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.String() {
		case "/v1/repos/o/r/pulls?after=7":
			_, _ = io.WriteString(w, `{"pulls":[`+pr+`],"next":9,"more":true}`)
		case "/v1/repos/o/r/pulls/3":
			_, _ = io.WriteString(w, pr)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, HTTP: srv.Client(), Token: func() (string, error) { return "x", nil }}
	page, err := c.Pulls(context.Background(), "o", "r", 7)
	if err != nil || page.Next != 9 || !page.More || len(page.Pulls) != 1 {
		t.Fatalf("%+v %v", page, err)
	}
	p, err := c.Pull(context.Background(), "o", "r", 3)
	if err != nil {
		t.Fatal(err)
	}
	if p.Number != 3 || p.User != nil || p.Head.Repo != nil || p.Base.Repo.ID != 1 || *p.MergeCommitSHA != "cc" || p.MergedAt == nil {
		t.Errorf("%+v", p)
	}
	var se *StatusError
	if _, err := c.Pulls(context.Background(), "o", "other", 0); !errors.As(err, &se) || se.Code != 503 {
		t.Errorf("%v", err)
	}
}
