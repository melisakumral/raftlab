package logging

import (
	"bytes"
	"strings"
	"testing"
)

func TestLevels(t *testing.T) {
	var b bytes.Buffer
	log, err := New(&b, "warn", false)
	if err != nil {
		t.Fatal(err)
	}
	log.Info("hidden")
	log.Warn("shown", "k", 1)
	if strings.Contains(b.String(), "hidden") || !strings.Contains(b.String(), "shown") {
		t.Errorf("output: %s", b.String())
	}
	if _, err := New(&b, "loud", false); err == nil {
		t.Error("unknown level accepted")
	}
}

func TestJSON(t *testing.T) {
	var b bytes.Buffer
	log, _ := New(&b, "", true)
	log.Info("hello", "job", "db-backup")
	if !strings.HasPrefix(b.String(), "{") || !strings.Contains(b.String(), `"job":"db-backup"`) {
		t.Errorf("output: %s", b.String())
	}
}
