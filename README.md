# github-gateway-client

GitHub のリポジトリのミラーを配る中継役（github-gateway）から読むための、Go の部品。依存は標準ライブラリだけ。

```go
hc, err := client.HTTPClient("/etc/github-gateway/ca.crt")
c := &client.Client{BaseURL: "https://gateway.example:8443", Token: client.TokenFile("/secrets/token"), HTTP: hc}

err = c.Follow(ctx, &client.MemoryCursor{}, func(ctx context.Context, ev client.Event) error {
	switch ev.Type {
	case client.TypeReset: // 全部を合わせ直す（最初につないだときも来る）
	case client.TypeRefs:  // ev.Repo を git で取り直す
	case client.TypePulls: // c.Pulls に、覚えておいた番号を渡して差分を読む
	case client.TypeRepo:  // 足された・外された・名前が変わった
	}
	return nil // エラーを返すと、間をおいて同じ知らせがもう一度来る
})
```

- 知らせは「少なくとも 1 回」届く。同じものが 2 回来てもよいように作る
- 番号（カーソル）は、受け取る関数が成功してから覚える。`CursorStore` を作れば、DB などに残せる
- git は動かさない。`GitURL` と `AuthHeader` を、自分の git の設定（`http.<URL>.extraHeader` と `http.sslCAInfo`）に渡す
- 知らない種類の知らせは、無視してよい
- PR は `Pulls(owner, name, after)` で読む。返ってきた `Next` を覚えておき、次に渡す。前に受け取った PR がもう一度来てもよいように作る
- `Event.TraceParent` は、知らせのもとになった処理のトレース（W3C Trace Context の `traceparent`）。トレースをつなぐときだけ使う。空のことも、壊れていることもあるので、使えなければ無視する。この部品は文字列を渡すだけで、OpenTelemetry には依存しない
