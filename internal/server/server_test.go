package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/raft"
)

func newTestServer(t *testing.T) (*Server, *Session, *httptest.Server) {
	t.Helper()
	sess, err := NewSession(SessionConfig{Scenario: "replication", Seed: 3, Speed: 1})
	if err != nil {
		t.Fatal(err)
	}
	sess.Advance(1500)
	srv, err := New(Config{Addr: "127.0.0.1:0", Token: "secret", Session: sess, Tick: 20 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, sess, ts
}

func get(t *testing.T, url, token string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set(TokenHeader, token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res, b
}

func post(t *testing.T, url, token, ctype, body string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if token != "" {
		req.Header.Set(TokenHeader, token)
	}
	req.Header.Set("Content-Type", ctype)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res, b
}

func TestCheckBind(t *testing.T) {
	for _, ok := range []string{"127.0.0.1:7979", "[::1]:80", "localhost:1"} {
		if err := CheckBind(ok, false); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"0.0.0.0:7979", "192.0.2.10:80", ":7979", "nope"} {
		if err := CheckBind(bad, false); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	if err := CheckBind("0.0.0.0:7979", true); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Addr: "0.0.0.0:1", Session: &Session{}}); err == nil {
		t.Fatal("New accepted a remote address")
	}
	if _, err := New(Config{Addr: "127.0.0.1:1"}); err == nil {
		t.Fatal("New accepted no session")
	}
}

func TestRandomToken(t *testing.T) {
	sess, _ := NewSession(SessionConfig{})
	s, err := New(Config{Addr: "127.0.0.1:0", Session: sess})
	if err != nil || len(s.Token()) != 32 {
		t.Fatalf("token %q %v", s.Token(), err)
	}
}

func TestTokenGuard(t *testing.T) {
	_, _, ts := newTestServer(t)
	if res, _ := get(t, ts.URL+"/api/state", ""); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d", res.StatusCode)
	}
	if res, _ := get(t, ts.URL+"/api/state", "wrong"); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong token: %d", res.StatusCode)
	}
	if res, _ := get(t, ts.URL+"/api/state?token=secret", ""); res.StatusCode != http.StatusOK {
		t.Fatalf("query token: %d", res.StatusCode)
	}
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/state", nil)
	req.Header.Set("Authorization", "Bearer secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("bearer: %d", res.StatusCode)
	}
	// The UI itself is public; the data is not.
	res, body := get(t, ts.URL+"/", "")
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), "raftlab") {
		t.Fatalf("index: %d", res.StatusCode)
	}
	if res.Header.Get("Cache-Control") != "no-cache" || res.Header.Get("X-Frame-Options") != "DENY" ||
		!strings.Contains(res.Header.Get("Content-Security-Policy"), "frame-ancestors 'none'") {
		t.Fatalf("headers: %v", res.Header)
	}
}

func TestControlNeedsHeaderTokenAndJSON(t *testing.T) {
	_, _, ts := newTestServer(t)
	body := `{"action":"kill","node":1}`
	if res, _ := post(t, ts.URL+"/api/control?token=secret", "", "application/json", body); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("query token on POST: %d", res.StatusCode)
	}
	if res, _ := post(t, ts.URL+"/api/control", "secret", "application/x-www-form-urlencoded", body); res.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("form post: %d", res.StatusCode)
	}
	if res, _ := get(t, ts.URL+"/api/control", "secret"); res.StatusCode == http.StatusOK {
		t.Fatalf("GET control: %d", res.StatusCode)
	}
	for _, bad := range []string{`{"action":"explode"}`, `{"action":"kill"}`, `{"action":"kill","node":9}`, `{"nope":1}`, `{`,
		`{"action":"speed","speed":99}`, `{"action":"scenario","scenario":"nope"}`, `{"action":"propose","cmd":"` + strings.Repeat("x", 50) + `"}`} {
		if res, _ := post(t, ts.URL+"/api/control", "secret", "application/json", bad); res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d", bad, res.StatusCode)
		}
	}
}

func TestControlsChangeTheCluster(t *testing.T) {
	_, sess, ts := newTestServer(t)
	ctl := func(body string) {
		t.Helper()
		if res, b := post(t, ts.URL+"/api/control", "secret", "application/json", body); res.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d %s", body, res.StatusCode, b)
		}
	}
	ld := sess.Frame().Snapshot.Leader
	if ld < 0 {
		t.Fatal("no leader after warm-up")
	}
	ctl(`{"action":"kill-leader"}`)
	if f := sess.Frame(); f.Snapshot.Nodes[ld].Alive || f.Snapshot.Leader >= 0 {
		t.Fatalf("leader still up: %+v", f.Snapshot.Leader)
	}
	sess.Advance(1000)
	if sess.Frame().Snapshot.Leader < 0 {
		t.Fatal("no new leader")
	}
	ctl(`{"action":"revive"}`)
	ctl(`{"action":"partition","groups":[[1,2],[3,4,5]]}`)
	if !sess.Frame().Snapshot.Partitioned {
		t.Fatal("not partitioned")
	}
	ctl(`{"action":"heal"}`)
	ctl(`{"action":"droprate","rate":0.2}`)
	ctl(`{"action":"propose","cmd":"set q=1"}`)
	ctl(`{"action":"pause"}`)
	if sess.Advance(500) {
		t.Fatal("advanced while paused")
	}
	ctl(`{"action":"resume"}`)
	ctl(`{"action":"speed","speed":0.5}`)
	if f := sess.Frame(); f.Speed != 0.5 || f.Paused {
		t.Fatalf("%+v", f)
	}
	st := sess.State()
	if len(st.Interventions) != 6 || !st.Safe {
		t.Fatalf("interventions %d safe %v", len(st.Interventions), st.Safe)
	}

	// The export of a session with interventions replays exactly.
	res, body := get(t, ts.URL+"/api/export", "secret")
	if !strings.Contains(res.Header.Get("Content-Disposition"), "raftlab-replication-seed3.json") {
		t.Fatalf("disposition %q", res.Header.Get("Content-Disposition"))
	}
	e, err := cluster.ReadExport(strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.Verify(e); err != nil {
		t.Fatalf("exported session does not replay: %v", err)
	}

	v := sess.State().Version
	ctl(`{"action":"scenario","scenario":"leader-crash","nodes":3,"seed":9}`)
	st = sess.State()
	if st.Version == v || st.Scenario != "leader-crash" || st.Spec.Nodes != 3 || len(st.Interventions) != 0 {
		t.Fatalf("%+v", st.Spec)
	}
	ctl(`{"action":"reset"}`)
}

func TestStateRecordsAndFrame(t *testing.T) {
	_, sess, ts := newTestServer(t)
	_, body := get(t, ts.URL+"/api/state", "secret")
	var st State
	if err := json.Unmarshal(body, &st); err != nil {
		t.Fatal(err)
	}
	if st.Scenario != "replication" || len(st.Scenarios) < 8 || len(st.Safety) != 5 || len(st.Snapshot.Nodes) != 5 {
		t.Fatalf("%+v", st.Spec)
	}
	if len(st.KV) == 0 || len(st.Buckets) == 0 || len(st.Terms) == 0 {
		t.Fatalf("kv %d buckets %d terms %d", len(st.KV), len(st.Buckets), len(st.Terms))
	}

	_, body = get(t, ts.URL+"/api/records?kinds=leader,commit&limit=5", "secret")
	var rr struct {
		Total   int `json:"total"`
		Records []struct {
			Seq  int    `json:"seq"`
			Kind string `json:"kind"`
		} `json:"records"`
	}
	if err := json.Unmarshal(body, &rr); err != nil {
		t.Fatal(err)
	}
	if rr.Total == 0 || len(rr.Records) > 5 || len(rr.Records) == 0 {
		t.Fatalf("%+v", rr)
	}
	if len(rr.Records) > 1 && rr.Records[0].Seq < rr.Records[1].Seq {
		t.Fatal("records are not newest first")
	}
	if res, _ := get(t, ts.URL+"/api/records?kinds=bogus", "secret"); res.StatusCode != http.StatusBadRequest {
		t.Fatal("bad kind accepted")
	}

	seq := rr.Records[len(rr.Records)-1].Seq
	_, body = get(t, ts.URL+"/api/frame?seq="+itoa(seq), "secret")
	var fr struct {
		Record   struct{ Seq int } `json:"record"`
		Snapshot cluster.Snapshot  `json:"snapshot"`
	}
	if err := json.Unmarshal(body, &fr); err != nil || fr.Record.Seq != seq || len(fr.Snapshot.Nodes) != 5 {
		t.Fatalf("frame: %v %+v", err, fr.Record)
	}
	for _, bad := range []string{"x", "-1", "99999999"} {
		if res, _ := get(t, ts.URL+"/api/frame?seq="+bad, "secret"); res.StatusCode != http.StatusBadRequest {
			t.Errorf("frame %s accepted", bad)
		}
	}
	_ = sess
}

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}

func TestEventStreamAndServe(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	req, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+"/api/events?token=secret", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<22)
	var clocks []float64
	for sc.Scan() && len(clocks) < 3 {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var f Frame
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &f); err != nil {
			t.Fatal(err)
		}
		clocks = append(clocks, f.Clock)
	}
	_ = res.Body.Close()
	if len(clocks) < 3 || clocks[2] <= clocks[0] {
		t.Fatalf("simulated clock did not advance over the stream: %v", clocks)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestSessionLimitPauses(t *testing.T) {
	sess, err := NewSession(SessionConfig{Scenario: "election", Limit: 50, Speed: 1})
	if err != nil {
		t.Fatal(err)
	}
	sess.Advance(3000)
	if f := sess.Frame(); !f.Limited {
		t.Fatal("limit not reached")
	}
	if sess.Advance(100) {
		t.Fatal("advanced past the limit")
	}
	if err := sess.Apply(Control{Action: "kill", Node: 1}); err == nil {
		t.Fatal("intervention accepted after the limit")
	}
	if _, err := NewSession(SessionConfig{Scenario: "nope"}); err == nil {
		t.Fatal("unknown scenario accepted")
	}
	if err := sess.Apply(Control{Action: "scenario", Scenario: "election", Nodes: 9}); err == nil {
		t.Fatal("9 nodes accepted")
	}
}

func TestKVStateUsesCommittedWrites(t *testing.T) {
	snap := cluster.Snapshot{Nodes: []cluster.NodeState{
		{Alive: true, Commit: 3, Log: logOf("noop", "set a=1", "set b=2", "set a=9")},
		{Alive: false, Commit: 4, Log: logOf("noop", "set a=1", "set b=2", "set a=9")},
	}}
	kv := kvState(snap)
	if len(kv) != 2 || kv[0].Key != "a" || kv[0].Value != "1" || kv[1].Value != "2" {
		t.Fatalf("%+v", kv)
	}
	if got := kvState(cluster.Snapshot{}); len(got) != 0 {
		t.Fatal("empty snapshot")
	}
}

func logOf(cmds ...string) []raft.Entry {
	out := make([]raft.Entry, len(cmds))
	for i, c := range cmds {
		out[i] = raft.Entry{Term: 1, Index: uint64(i + 1), Cmd: c}
	}
	return out
}
