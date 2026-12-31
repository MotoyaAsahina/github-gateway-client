package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// 知らせの種類。
const (
	TypeRefs  = "refs"  // ref が変わった。Repo と Changes
	TypePulls = "pulls" // PR が変わった。Repo と Numbers。Pulls で差分を読む
	TypeRepo  = "repo"  // リポジトリが変わった。Repo と Action
	TypeReset = "reset" // 全部を合わせ直す。Reason
)

// Repo の知らせの Action。
const (
	ActionAdded         = "added"
	ActionRemoved       = "removed"
	ActionRenamed       = "renamed"                // OldFullName
	ActionDefaultBranch = "default_branch_changed" // DefaultBranch
)

// Event は 1 つの知らせ。種類によって、使う項目が違う。
type Event struct {
	ID   int64  `json:"-"`
	Type string `json:"-"`

	Repo          EventRepo `json:"repo"`
	Changes       []Change  `json:"changes"`
	Numbers       []int     `json:"numbers"`
	Action        string    `json:"action"`
	OldFullName   string    `json:"old_full_name"`
	DefaultBranch string    `json:"default_branch"`
	Reason        string    `json:"reason"`

	// TraceParent は、この知らせのもとになった処理のトレース（W3C Trace Context の traceparent）。
	// ないこともあり、形は確かめずに渡す。使わなければ無視してよい。
	TraceParent string `json:"traceparent"`
}

// EventRepo は知らせのリポジトリ。
type EventRepo struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
}

// Change は 1 つの ref の変化。作られたときは Before が、消えたときは After が空。
type Change struct {
	Ref    string    `json:"ref"`
	Before string    `json:"before"`
	After  string    `json:"after"`
	Forced bool      `json:"forced"`
	At     time.Time `json:"at"`
}

// CursorStore は、受け終わった番号を覚える先。まだなければ Load は 0 を返す。
type CursorStore interface {
	Load(ctx context.Context) (int64, error)
	Save(ctx context.Context, id int64) error
}

// MemoryCursor は、プロセスの中だけで覚える。起動のたびに reset から始まる。
type MemoryCursor struct {
	mu sync.Mutex
	id int64
}

// Load は覚えた番号。
func (m *MemoryCursor) Load(context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.id, nil
}

// Save は番号を覚える。
func (m *MemoryCursor) Save(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id = id
	return nil
}

const (
	maxEvent = 8 << 20          // 1 行の上限
	silence  = 90 * time.Second // これだけ何も来なければ（中継役は 25 秒ごとに何か送る）、つなぎ直す
	minWait  = time.Second
	maxWait  = time.Minute
)

// Follow は、ctx が終わるまで知らせを受け続ける。切れたらつなぎ直し、覚えた番号の続きから受ける。
//
// f は 1 つずつ順に呼ぶ。f がエラーを返すと番号を進めず、間をおいて同じ知らせからやり直す。
func (c *Client) Follow(ctx context.Context, cur CursorStore, f func(context.Context, Event) error) error {
	wait := minWait
	for {
		progress, err := c.stream(ctx, cur, f)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if progress {
			wait = minWait
		}
		sleep := wait + rand.N(wait/2+1) //nolint:gosec // 揃ってつなぎ直さないためだけ
		if err == nil {
			sleep = minWait // 中継役は決まった時間で切る。失敗ではない
		} else {
			wait = min(2*wait, maxWait)
			if c.OnError != nil {
				c.OnError(err, sleep)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
	}
}

// stream は 1 回つなぐ。progress は、番号が 1 つでも進んだか。
func (c *Client) stream(ctx context.Context, cur CursorStore, f func(context.Context, Event) error) (progress bool, err error) {
	id, err := cur.Load(ctx)
	if err != nil {
		return false, fmt.Errorf("cursor: %w", err)
	}
	h := http.Header{"Accept": {"text/event-stream"}}
	if id > 0 {
		h.Set("Last-Event-Id", strconv.FormatInt(id, 10))
	}
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	resp, err := c.do(cctx, "/v1/events", h)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()

	errSilent := errors.New("no data from the gateway")
	dog := time.AfterFunc(silence, func() { cancel(errSilent) })
	defer dog.Stop()
	r := bufio.NewReader(resp.Body)
	for {
		dog.Reset(silence)
		ev, data, err := readEvent(r)
		dog.Stop() // f は長くかかってよい
		if err != nil {
			if cause := context.Cause(cctx); cause != nil {
				err = cause
			}
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return progress, err
		}
		if data != "" {
			if err := json.Unmarshal([]byte(data), &ev); err != nil {
				return progress, fmt.Errorf("event %d: %w", ev.ID, err)
			}
			if err := f(ctx, ev); err != nil {
				return progress, err
			}
		}
		if ev.ID > 0 && ev.ID != id {
			if err := cur.Save(ctx, ev.ID); err != nil {
				return progress, fmt.Errorf("cursor: %w", err)
			}
			id, progress = ev.ID, true
		}
	}
}

// readEvent は SSE の 1 つ分を読む。data のないもの（番号だけ進める・生きている印）は data が空。
// 途中で切れたものは捨てて io.EOF を返す。
func readEvent(r *bufio.Reader) (ev Event, data string, err error) {
	ev.Type = "message"
	n := 0
	var lines []string
	for {
		line, err := r.ReadSlice('\n')
		full := string(line)
		for errors.Is(err, bufio.ErrBufferFull) && n+len(full) <= maxEvent {
			line, err = r.ReadSlice('\n')
			full += string(line)
		}
		if n += len(full); n > maxEvent {
			return ev, "", errors.New("event is too large")
		}
		if err != nil {
			return ev, "", err
		}
		full = strings.TrimRight(full, "\r\n")
		if full == "" {
			return ev, strings.Join(lines, "\n"), nil
		}
		k, v, _ := strings.Cut(full, ":")
		v = strings.TrimPrefix(v, " ")
		switch k {
		case "id":
			if ev.ID, err = strconv.ParseInt(v, 10, 64); err != nil {
				return ev, "", errors.New("invalid event id")
			}
		case "event":
			ev.Type = v
		case "data":
			lines = append(lines, v)
		}
	}
}
