package iflow

import (
	"os"
	"path/filepath"

	"github.com/chenhg5/cc-connect/core"
)

// listIFlowSessions returns sessions from ~/.iflow.
// iFlow stores session state under IFLOW_HOME; session listing is best-effort.
func listIFlowSessions(workDir string) ([]core.AgentSessionInfo, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	iflowHome := os.Getenv("IFLOW_HOME")
	if iflowHome == "" {
		iflowHome = filepath.Join(homeDir, ".iflow")
	}
	configDir := filepath.Join(iflowHome, "config")
	projectsPath := filepath.Join(configDir, "projects.json")
	if _, err := os.Stat(projectsPath); err != nil {
		return nil, nil
	}
	absWorkDir, _ := filepath.Abs(workDir)
	_ = absWorkDir

	var sessions []core.AgentSessionInfo
	historyDir := filepath.Join(iflowHome, "history")
	_ = filepath.Walk(historyDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		name := info.Name()
		if len(name) < 10 {
			return nil
		}
		sessions = append(sessions, core.AgentSessionInfo{
			ID:           name,
			Summary:      "",
			MessageCount: 0,
			ModifiedAt:   info.ModTime(),
		})
		return nil
	})
	return sessions, nil
}

func getSessionHistory(_ string, _ int) ([]core.HistoryEntry, error) {
	return nil, nil
}
