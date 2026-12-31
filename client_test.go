package client

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// script は、つなぐたびに次の返事をする偽の中継役。
type script struct {
	steps []func(w http.ResponseWriter, r *http.Request)
	seen  []string // 来た Last-Event-ID
}

func (s *script) RoundTrip(r *http.Request) (*http.Response, error) {
	s.seen = append(s.seen, r.Header.Get("Last-Event-ID"))
	if len(s.steps) == 0 {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	f := s.steps[0]
	s.steps = s.steps[1:]
	w := httptest.NewRecorder()
	f(w, r)
	return w.Result(), nil
}

func body(s string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(s)) }
}

func status(c int) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(c) }
}

func follow(t *testing.T, s *script, run time.Duration, f func(Event) error) (errs []error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), run)
	defer cancel()
	c := &Client{BaseURL: "https://gw", Token: func() (string, error) { return "tok", nil }, HTTP: &http.Client{Transport: s},
		OnError: func(err error, _ time.Duration) { errs = append(errs, err) }}
	if err := c.Follow(ctx, &MemoryCursor{}, func(_ context.Context, e Event) error { return f(e) }); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Follow: %v", err)
	}
	return errs
}

func TestFollowResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		long := strings.Repeat("x", 100_000) // bufio の大きさを超える行
		s := &script{steps: []func(http.ResponseWriter, *http.Request){
			body("id: 5\nevent: reset\ndata: {\"reason\":\"start\"}\n\n: ping\nid: 7\n\n"),
			body("id: 8\nevent: refs\ndata: {\"repo\":{\"id\":1,\"full_name\":\"o/n\"},\"changes\":[{\"ref\":\"" + long + "\",\"after\":\"a\"}]}\n\n" +
				"id: 9\nevent: refs\ndata: {\"repo\""), // 途中で切れた
			status(http.StatusServiceUnavailable),
		}}
		var got []string
		errs := follow(t, s, 10*time.Second, func(e Event) error {
			got = append(got, fmt.Sprint(e.ID, e.Type, e.Repo.FullName, len(e.Changes)))
			return nil
		})
		if want := "[5reset 0 8refso/n 1]"; strings.ReplaceAll(fmt.Sprint(got), " ", "") != strings.ReplaceAll(want, " ", "") {
			t.Errorf("got %v", got)
		}
		if fmt.Sprint(s.seen) != "[ 7 8 8]" {
			t.Errorf("番号の続きから受けていない: %q", s.seen)
		}
		if len(errs) != 1 {
			t.Errorf("errs: %v", errs)
		}
	})
}

func TestFollowTraceParent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		s := &script{steps: []func(http.ResponseWriter, *http.Request){
			body("id: 3\nevent: refs\ndata: {\"repo\":{\"id\":1},\"traceparent\":\"" + tp + "\"}\n\n" +
				"id: 4\nevent: refs\ndata: {\"repo\":{\"id\":1}}\n\n" +
				"id: 5\nevent: refs\ndata: {\"repo\":{\"id\":1},\"traceparent\":\"broken\"}\n\n"),
		}}
		var got []string
		errs := follow(t, s, 5*time.Second, func(e Event) error {
			got = append(got, fmt.Sprintf("%d %q", e.ID, e.TraceParent))
			return nil
		})
		// ない・壊れているときも、知らせはそのまま届く
		if want := []string{`3 "` + tp + `"`, `4 ""`, `5 "broken"`}; !slices.Equal(got, want) || len(errs) != 0 {
			t.Errorf("got %v errs %v", got, errs)
		}
	})
}

func TestFollowRetriesSameEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		one := body("id: 3\nevent: repo\ndata: {\"action\":\"added\"}\n\nid: 4\nevent: repo\ndata: {}\n\n")
		s := &script{steps: []func(http.ResponseWriter, *http.Request){one, one}}
		var got []int64
		follow(t, s, 10*time.Second, func(e Event) error {
			got = append(got, e.ID)
			if len(got) == 1 {
				return errors.New("失敗")
			}
			return nil
		})
		if fmt.Sprint(got) != "[3 3 4]" || fmt.Sprint(s.seen) != "[  4]" {
			t.Errorf("got %v seen %q", got, s.seen)
		}
	})
}

func TestFollowBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{}
		for range 100 {
			s.steps = append(s.steps, status(http.StatusUnauthorized))
		}
		errs := follow(t, s, 10*time.Minute, func(Event) error { return nil })
		if n := len(errs); n < 8 || n > 18 {
			t.Errorf("10 分で %d 回つないだ", n)
		}
	})
}

type stuck struct{ ctx context.Context }

func (s stuck) Read([]byte) (int, error) { <-s.ctx.Done(); return 0, s.ctx.Err() }
func (stuck) Close() error               { return nil }

type stuckTransport struct{ n int }

func (s *stuckTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	s.n++
	return &http.Response{StatusCode: 200, Body: stuck{r.Context()}, Request: r}, nil
}

func TestFollowReconnectsWhenSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &stuckTransport{}
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Second)
		defer cancel()
		c := &Client{BaseURL: "https://gw", Token: func() (string, error) { return "t", nil }, HTTP: &http.Client{Transport: tr}}
		_ = c.Follow(ctx, &MemoryCursor{}, func(context.Context, Event) error { return nil })
		if tr.n != 3 {
			t.Errorf("%d 回つないだ", tr.n)
		}
	})
}

func TestAPI(t *testing.T) {
	m := http.NewServeMux()
	m.HandleFunc("GET /v1/repos", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`[{"id":1,"full_name":"o/n"}]`))
	})
	m.HandleFunc("GET /v1/repos/o/n/refs", body(`[{"ref":"refs/heads/main","sha":"a"}]`))
	m.HandleFunc("GET /moved", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/v1/repos", http.StatusFound) })
	s := httptest.NewTLSServer(m)
	defer s.Close()
	dir := t.TempDir()
	ca, tok := filepath.Join(dir, "ca"), filepath.Join(dir, "tok")
	_ = os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0o600)
	_ = os.WriteFile(tok, []byte("tok\n"), 0o600)
	h, err := HTTPClient(ca)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{BaseURL: s.URL + "/", Token: TokenFile(tok), HTTP: h}
	if r, err := c.Repos(t.Context()); err != nil || len(r) != 1 || r[0].FullName != "o/n" {
		t.Errorf("Repos: %v %v", r, err)
	}
	if r, err := c.Refs(t.Context(), "o", "n"); err != nil || len(r) != 1 || r[0].SHA != "a" {
		t.Errorf("Refs: %v %v", r, err)
	}
	if _, err := c.Repo(t.Context(), "o", "x"); !IsNotFound(err) {
		t.Errorf("Repo: %v", err)
	}
	if err := c.get(t.Context(), "/moved", new(any)); err == nil {
		t.Error("リダイレクトを追った")
	}
	if u := c.GitURL("o", "n"); u != s.URL+"/git/o/n.git" {
		t.Error(u)
	}
	c.HTTP = &http.Client{}
	if _, err := c.Repos(t.Context()); err == nil {
		t.Error("知らない CA を受け入れた")
	}
	_ = os.WriteFile(tok, []byte("a\nb"), 0o600)
	if _, err := c.AuthHeader(); err == nil {
		t.Error("壊れたトークンを受け入れた")
	}
}
