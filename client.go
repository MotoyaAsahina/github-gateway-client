// Package client は、GitHub のリポジトリのミラーを配る中継役（github-gateway）から読むための部品。
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Client は中継役の口。同時に使ってよい。
type Client struct {
	BaseURL string                 // https://host:port
	Token   func() (string, error) // 要求のたびに呼ぶ（入れ替えが効くように）
	HTTP    *http.Client           // HTTPClient で作る。知らせは長くつなぐので、全体の Timeout は付けない

	// OnError は、Follow がつなぎ直す前に、その理由と待つ時間を受ける（ログ用）。なくてもよい。
	OnError func(err error, wait time.Duration)
}

// HTTPClient は、caFile の CA だけを信じる http.Client を作る。リダイレクトは追わない。
func HTTPClient(caFile string) (*http.Client, error) {
	b, err := os.ReadFile(caFile) //nolint:gosec // 呼ぶ側の設定
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("%s: no certificate", caFile)
	}
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:       &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
			IdleConnTimeout:       30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// TokenFile は、ファイルからトークンを読む関数を作る。
func TokenFile(path string) func() (string, error) {
	return func() (string, error) {
		b, err := os.ReadFile(path) //nolint:gosec // 呼ぶ側の設定
		if err != nil {
			return "", err
		}
		t := strings.TrimSpace(string(b))
		if t == "" || strings.ContainsAny(t, " \r\n") {
			return "", fmt.Errorf("%s: not a token", path)
		}
		return t, nil
	}
}

// AuthHeader は Authorization ヘッダーの値。git の http.<URL>.extraHeader に "Authorization: " を付けて渡せる。
func (c *Client) AuthHeader() (string, error) {
	t, err := c.Token()
	if err != nil {
		return "", err
	}
	return "Bearer " + t, nil
}

// GitURL は git の URL。
func (c *Client) GitURL(owner, name string) string {
	return c.base() + "/git/" + url.PathEscape(owner) + "/" + url.PathEscape(name) + ".git"
}

func (c *Client) base() string { return strings.TrimRight(c.BaseURL, "/") }

// StatusError は、200 でない応答。
type StatusError struct{ Code int }

func (e *StatusError) Error() string {
	return fmt.Sprintf("gateway: %d %s", e.Code, http.StatusText(e.Code))
}

// IsNotFound は、ないか、読むことを許されていないリポジトリだったか。
func IsNotFound(err error) bool {
	var e *StatusError
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}

func (c *Client) do(ctx context.Context, path string, h http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base()+path, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range h {
		req.Header[k] = v
	}
	auth, err := c.AuthHeader()
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", auth)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, &StatusError{resp.StatusCode}
	}
	return resp, nil
}

func (c *Client) get(ctx context.Context, path string, v any) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	resp, err := c.do(ctx, path, nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(v)
}

// Repo は読めるリポジトリ。
type Repo struct {
	ID            int64     `json:"id"`
	FullName      string    `json:"full_name"`
	DefaultBranch string    `json:"default_branch"`
	Private       bool      `json:"private"`
	Archived      bool      `json:"archived"`
	HTMLURL       string    `json:"html_url"`
	FetchedAt     time.Time `json:"fetched_at"`
}

// Ref は ref の先。
type Ref struct {
	Ref string `json:"ref"`
	SHA string `json:"sha"`
}

// Repos は読めるリポジトリの一覧。
func (c *Client) Repos(ctx context.Context) ([]Repo, error) {
	var out []Repo
	err := c.get(ctx, "/v1/repos", &out)
	return out, err
}

func repoPath(owner, name string) string {
	return "/v1/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name)
}

// Repo は 1 つのリポジトリ。
func (c *Client) Repo(ctx context.Context, owner, name string) (Repo, error) {
	var out Repo
	err := c.get(ctx, repoPath(owner, name), &out)
	return out, err
}

// Refs は ref の一覧（refs/heads/*・refs/tags/*・refs/pull/*/head）。
func (c *Client) Refs(ctx context.Context, owner, name string) ([]Ref, error) {
	var out []Ref
	err := c.get(ctx, repoPath(owner, name)+"/refs", &out)
	return out, err
}

// Pull は PR。GitHub の REST と同じ名前の項目のうち、中継役が持つものだけ。
type Pull struct {
	Number   int        `json:"number"`
	Title    string     `json:"title"`
	State    string     `json:"state"` // open | closed
	Draft    bool       `json:"draft"`
	HTMLURL  string     `json:"html_url"`
	User     *User      `json:"user"` // 消えたユーザーは nil
	Head     PullBranch `json:"head"`
	Base     PullBranch `json:"base"`
	Created  time.Time  `json:"created_at"`
	Updated  time.Time  `json:"updated_at"`
	ClosedAt *time.Time `json:"closed_at"`
	MergedAt *time.Time `json:"merged_at"`

	// MergeCommitSHA は、マージされた PR だけにある（GitHub は、マージの前には試しのマージコミットを入れる）。
	MergeCommitSHA *string `json:"merge_commit_sha"`
}

// User は GitHub のユーザー。
type User struct {
	Login string `json:"login"`
}

// PullBranch は PR の元か先のブランチ。
type PullBranch struct {
	Ref  string    `json:"ref"`
	SHA  string    `json:"sha"`
	User *User     `json:"user"`
	Repo *PullRepo `json:"repo"` // 消えたフォークは nil
}

// PullRepo は PR の元か先のリポジトリ。
type PullRepo struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
}

// PullPage は PR の控えの 1 ページ。
type PullPage struct {
	Pulls []Pull `json:"pulls"`
	Next  int64  `json:"next"` // 次に after に渡す番号。最後のページのあとも、覚えておいて次の差分に使う
	More  bool   `json:"more"` // まだ続きがある
}

// Pulls は、番号 after より後に変わった PR の 1 ページ。after が 0 なら最初から。
//
// 中継役が控えを作り直したときは、前の番号を渡しても、すべてが改めて届く。
// 控えがまだできていないときは StatusError の 503 になる。
func (c *Client) Pulls(ctx context.Context, owner, name string, after int64) (PullPage, error) {
	var out PullPage
	err := c.get(ctx, repoPath(owner, name)+"/pulls?after="+strconv.FormatInt(after, 10), &out)
	return out, err
}

// Pull は PR 1 件。
func (c *Client) Pull(ctx context.Context, owner, name string, number int) (Pull, error) {
	var out Pull
	err := c.get(ctx, repoPath(owner, name)+"/pulls/"+strconv.Itoa(number), &out)
	return out, err
}
