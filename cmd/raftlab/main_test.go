package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(args, &out, &errb)
	return code, out.String(), errb.String()
}

func TestUsageAndVersion(t *testing.T) {
	code, out, _ := runCLI(t)
	for _, c := range []string{"run", "scenario", "replay", "serve"} {
		if code != 0 || !strings.Contains(out, c) {
			t.Errorf("usage lacks %s: %d %s", c, code, out)
		}
	}
	if code, out, _ := runCLI(t, "version"); code != 0 || !strings.HasPrefix(out, "raftlab ") {
		t.Errorf("version: %d %s", code, out)
	}
	if code, _, errs := runCLI(t, "bogus"); code != 2 || !strings.Contains(errs, "unknown command") {
		t.Errorf("unknown command: %d %s", code, errs)
	}
	if code, _, _ := runCLI(t, "run", "-h"); code != 0 {
		t.Errorf("-h exit %d", code)
	}
}

func TestRun(t *testing.T) {
	code, out, _ := runCLI(t, "run", "-nodes", "3", "-seed", "5", "-duration", "4s", "-crash-leader-at", "1.5s", "-restart-at", "3s", "-strict")
	if code != 0 || !strings.Contains(out, "crash") || !strings.Contains(out, "election-safety") || strings.Contains(out, "VIOLATED") {
		t.Fatalf("run: %d\n%s", code, out)
	}
	code, out, _ = runCLI(t, "run", "-duration", "2s", "-format", "json")
	var s struct {
		Safe   bool   `json:"safe"`
		Nodes  int    `json:"nodes"`
		Digest string `json:"digest"`
	}
	if err := json.Unmarshal([]byte(out), &s); err != nil || code != 0 || !s.Safe || s.Nodes != 5 || len(s.Digest) != 64 {
		t.Fatalf("json: %v %+v", err, s)
	}
	_, out, _ = runCLI(t, "run", "-duration", "2s", "-isolate-leader-at", "1s", "-heal-at", "1.5s", "-events", "-kinds", "partition,heal", "-format", "markdown")
	if !strings.Contains(out, "| partition |") || !strings.Contains(out, "| heal |") {
		t.Fatalf("events markdown:\n%s", out)
	}
	code, out, _ = runCLI(t, "run", "-spec", "../../testdata/custom-spec.json")
	if code != 0 || !strings.Contains(out, "double-fault") {
		t.Fatalf("spec: %d %s", code, out)
	}
	for _, bad := range [][]string{
		{"run", "-nodes", "9"}, {"run", "-format", "xml"}, {"run", "-kinds", "nope"},
		{"run", "-duration", "0s"}, {"run", "extra"}, {"run", "-spec", "missing.json"},
	} {
		if code, _, _ := runCLI(t, bad...); code != 1 {
			t.Errorf("%v: exit %d", bad, code)
		}
	}
}

func TestScenario(t *testing.T) {
	code, out, _ := runCLI(t, "scenario", "list")
	if code != 0 || !strings.Contains(out, "partition") || !strings.Contains(out, "rolling-restart") {
		t.Fatalf("list: %d %s", code, out)
	}
	if _, out, _ := runCLI(t, "scenario", "list", "-format", "markdown"); !strings.Contains(out, "`quorum-loss`") {
		t.Fatalf("list markdown: %s", out)
	}
	code, out, _ = runCLI(t, "scenario", "partition", "-nodes", "7", "-seed", "3", "-strict")
	if code != 0 || !strings.Contains(out, "scenario partition: 7 servers, seed 3") {
		t.Fatalf("partition: %d %s", code, out)
	}
	if code, _, errs := runCLI(t, "scenario", "nope"); code != 1 || !strings.Contains(errs, "unknown scenario") {
		t.Fatalf("unknown: %d %s", code, errs)
	}
	if code, _, _ := runCLI(t, "scenario"); code != 1 {
		t.Fatal("no name accepted")
	}
}

func TestExportAndReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run.json")
	code, _, errs := runCLI(t, "scenario", "leader-crash", "-export", path)
	if code != 0 || !strings.Contains(errs, "trace written") {
		t.Fatalf("export: %d %s", code, errs)
	}
	code, out, errs := runCLI(t, "replay", path, "-kinds", "leader,crash,restart")
	if code != 0 || !strings.Contains(errs, "replay verified") || !strings.Contains(out, "crash") {
		t.Fatalf("replay: %d %s %s", code, out, errs)
	}
	code, out, _ = runCLI(t, "replay", path, "-step", "700")
	if code != 0 || !strings.Contains(out, "after event #700") || !strings.Contains(out, "SERVER") {
		t.Fatalf("step: %d %s", code, out)
	}
	if code, out, _ := runCLI(t, "replay", path, "-summary", "-format", "json"); code != 0 || !strings.Contains(out, `"safe": true`) {
		t.Fatalf("summary: %d %s", code, out)
	}
	if code, out, _ := runCLI(t, "replay", path, "-node", "1", "-from", "0", "-to", "50", "-heartbeats"); code != 0 || !strings.Contains(out, "S1") {
		t.Fatalf("node filter: %d %s", code, out)
	}
	if code, _, _ := runCLI(t, "replay", path, "-step", "99999999"); code != 1 {
		t.Fatal("step past the end accepted")
	}

	// A tampered trace no longer reproduces.
	b, _ := os.ReadFile(path)
	tampered := strings.Replace(string(b), `"seed": 1,`, `"seed": 2,`, 1)
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, errs := runCLI(t, "replay", bad); code != exitDiverged || !strings.Contains(errs, "diverged") {
		t.Fatalf("tampered: %d %s", code, errs)
	}
	if code, _, _ := runCLI(t, "replay"); code != 1 {
		t.Fatal("no file accepted")
	}
	if code, _, _ := runCLI(t, "replay", filepath.Join(dir, "missing.json")); code != 1 {
		t.Fatal("missing file accepted")
	}
}

func TestServeLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	addrc := make(chan string, 1)
	oldCtx, oldListen := serveCtx, serveListening
	serveCtx = func() (context.Context, context.CancelFunc) { return ctx, cancel }
	serveListening = func(a string) { addrc <- a }
	defer func() { serveCtx, serveListening = oldCtx, oldListen }()

	var out bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"serve", "-addr", "127.0.0.1:0", "-token", "t0k", "-warmup", "1s", "-log-level", "warn"}, &out, io.Discard)
	}()
	var addr string
	select {
	case addr = <-addrc:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not start")
	}
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/api/state", nil)
	req.Header.Set("X-Raftlab-Token", "t0k")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var st struct {
		Clock float64 `json:"clock"`
	}
	_ = json.NewDecoder(res.Body).Decode(&st)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || st.Clock < 1000 {
		t.Fatalf("state: %d clock %v", res.StatusCode, st.Clock)
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("serve exit %d", code)
	}
	if !strings.Contains(out.String(), "token=t0k") {
		t.Fatalf("banner: %s", out.String())
	}
	for _, bad := range [][]string{
		{"serve", "-addr", "0.0.0.0:0"}, {"serve", "-speed", "9"}, {"serve", "-scenario", "nope"},
		{"serve", "-log-level", "loud"}, {"serve", "extra"},
	} {
		if code, _, _ := runCLI(t, bad...); code != 1 {
			t.Errorf("%v: exit %d", bad, code)
		}
	}
}
