package iflow

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestListIFlowSessionsReadsACPSessionsForWorkDir(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("IFLOW_HOME", tmp)

	sessionDir := filepath.Join(tmp, "acp", "sessions")
	if err := os.MkdirAll(sessionDir, 0o755); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}

	workDir := filepath.Join(tmp, "project")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(project) error = %v", err)
	}

	data := `{
  "sessionId": "sess-1",
  "cwd": "` + workDir + `",
  "lastActivity": "2026-03-12T07:19:44.000Z",
  "chatHistory": [
    {"role":"user","parts":[{"text":"hello"}]},
    {"role":"model","parts":[{"text":"first line\nsecond line"}]}
  ]
}`
	if err := os.WriteFile(filepath.Join(sessionDir, "sess-1.json"), []byte(data), 0o644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	other := `{"sessionId":"sess-2","cwd":"` + filepath.Join(tmp, "other") + `","lastActivity":"2026-03-12T07:00:00.000Z","chatHistory":[]}`
	if err := os.WriteFile(filepath.Join(sessionDir, "sess-2.json"), []byte(other), 0o644); err != nil {
		t.Fatalf("WriteFile(other) error = %v", err)
	}

	sessions, err := listIFlowSessions(workDir)
	if err != nil {
		t.Fatalf("listIFlowSessions() error = %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("len(sessions) = %d, want 1", len(sessions))
	}
	if sessions[0].ID != "sess-1" {
		t.Fatalf("sessions[0].ID = %q, want %q", sessions[0].ID, "sess-1")
	}
	if sessions[0].MessageCount != 2 {
		t.Fatalf("sessions[0].MessageCount = %d, want 2", sessions[0].MessageCount)
	}
	if !strings.Contains(sessions[0].Summary, "first line second line") {
		t.Fatalf("sessions[0].Summary = %q, want flattened model text", sessions[0].Summary)
	}
}
