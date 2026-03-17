package iflow

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type acpSessionSnapshot struct {
	SessionID    string `json:"sessionId"`
	Cwd          string `json:"cwd"`
	LastActivity string `json:"lastActivity"`
	ChatHistory  []struct {
		Role  string `json:"role"`
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	} `json:"chatHistory"`
}

// listIFlowSessions returns ACP sessions from ~/.iflow/acp/sessions filtered by cwd.
func listIFlowSessions(workDir string) ([]core.AgentSessionInfo, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	iflowHome := os.Getenv("IFLOW_HOME")
	if iflowHome == "" {
		iflowHome = filepath.Join(homeDir, ".iflow")
	}
	sessionDir := filepath.Join(iflowHome, "acp", "sessions")
	if _, err := os.Stat(sessionDir); err != nil {
		return nil, nil
	}

	absWorkDir, err := filepath.Abs(workDir)
	if err != nil {
		absWorkDir = workDir
	}

	var sessions []core.AgentSessionInfo
	_ = filepath.Walk(sessionDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || filepath.Ext(path) != ".json" {
			return nil
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		var snap acpSessionSnapshot
		if err := json.Unmarshal(data, &snap); err != nil {
			return nil
		}
		if snap.SessionID == "" || snap.Cwd == "" {
			return nil
		}

		absCwd, err := filepath.Abs(snap.Cwd)
		if err == nil && absCwd != absWorkDir {
			return nil
		}

		summary := ""
		messageCount := 0
		for _, entry := range snap.ChatHistory {
			if entry.Role == "user" || entry.Role == "model" {
				messageCount++
			}
			if entry.Role != "model" || summary != "" {
				continue
			}
			for _, part := range entry.Parts {
				text := strings.TrimSpace(part.Text)
				if text == "" {
					continue
				}
				summary = truncateSummary(text)
				break
			}
		}

		modifiedAt := info.ModTime()
		if snap.LastActivity != "" {
			if ts, err := time.Parse(time.RFC3339Nano, snap.LastActivity); err == nil {
				modifiedAt = ts
			}
		}

		sessions = append(sessions, core.AgentSessionInfo{
			ID:           snap.SessionID,
			Summary:      summary,
			MessageCount: messageCount,
			ModifiedAt:   modifiedAt,
		})
		return nil
	})

	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].ModifiedAt.After(sessions[j].ModifiedAt)
	})
	return sessions, nil
}

func truncateSummary(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	text = strings.ReplaceAll(text, "\n", " ")
	text = strings.Join(strings.Fields(text), " ")
	runes := []rune(text)
	if len(runes) <= 80 {
		return text
	}
	return string(runes[:80]) + "..."
}

func getSessionHistory(_ string, _ int) ([]core.HistoryEntry, error) {
	return nil, nil
}
