// Package iflow implements the iFlow CLI agent adapter via ACP (Agent Client Protocol).
// Requires: npm install -g @iflow-ai/iflow-cli
// iFlow uses --experimental-acp for WebSocket-based ACP communication.
package iflow

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/chenhg5/cc-connect/core"
)

func init() {
	core.RegisterAgent("iflow", New)
}

// Agent drives iFlow CLI via ACP (--experimental-acp).
//
// Modes (maps to iFlow CLI flags):
//   - "default": manual approval for actions
//   - "autoEdit": auto-approve edits, ask for shell
//   - "yolo": auto-approve all (--yolo)
//   - "plan": plan mode only (--plan)
type Agent struct {
	workDir    string
	baseDir    string
	targets    []core.ProjectTarget
	model      string
	mode       string
	cmd        string
	sessionEnv []string
	mu         sync.Mutex
}

func New(opts map[string]any) (core.Agent, error) {
	workDir, _ := opts["work_dir"].(string)
	if workDir == "" {
		workDir = "."
	}
	model, _ := opts["model"].(string)
	mode, _ := opts["mode"].(string)
	mode = normalizeMode(mode)
	baseDir, _ := opts["base_dir"].(string)
	cmd, _ := opts["cmd"].(string)
	if cmd == "" {
		cmd = "iflow"
	}

	if _, err := exec.LookPath(cmd); err != nil {
		return nil, fmt.Errorf("iflow: %q CLI not found in PATH, install with: npm install -g @iflow-ai/iflow-cli", cmd)
	}

	return &Agent{
		workDir: workDir,
		baseDir: baseDir,
		model:   model,
		mode:    mode,
		cmd:     cmd,
	}, nil
}

func normalizeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "autoedit", "auto-edit", "auto_edit", "edit":
		return "autoEdit"
	case "yolo", "force":
		return "yolo"
	case "plan":
		return "plan"
	default:
		return "default"
	}
}

func (a *Agent) Name() string { return "iflow" }

func (a *Agent) SetModel(model string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.model = model
	slog.Info("iflow: model changed", "model", model)
}

func (a *Agent) GetModel() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.model
}

func (a *Agent) SetWorkDir(dir string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.workDir = dir
	slog.Info("iflow: work_dir changed", "work_dir", dir)
}

func (a *Agent) GetWorkDir() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.workDir
}

func (a *Agent) SetTargets(targets []core.ProjectTarget) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.targets = targets
}

func (a *Agent) FavoriteProjects() []core.ProjectTarget {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]core.ProjectTarget, len(a.targets))
	copy(result, a.targets)
	return result
}

func (a *Agent) ListProjects() []core.ProjectTarget {
	a.mu.Lock()
	configTargets := a.targets
	baseDir := a.baseDir
	a.mu.Unlock()
	return core.ResolveProjectTargets(configTargets, baseDir)
}

func (a *Agent) SetSessionEnv(env []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sessionEnv = env
}

func (a *Agent) StartSession(ctx context.Context, sessionID string) (core.AgentSession, error) {
	a.mu.Lock()
	workDir := a.workDir
	model := a.model
	mode := a.mode
	cmd := a.cmd
	sessionEnv := make([]string, len(a.sessionEnv))
	copy(sessionEnv, a.sessionEnv)
	a.mu.Unlock()

	return newIFlowSession(ctx, cmd, workDir, model, mode, sessionID, sessionEnv)
}

func (a *Agent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return listIFlowSessions(a.workDir)
}

func (a *Agent) GetSessionHistory(_ context.Context, sessionID string, limit int) ([]core.HistoryEntry, error) {
	return getSessionHistory(sessionID, limit)
}

func (a *Agent) Stop() error { return nil }

func (a *Agent) SetMode(mode string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mode = normalizeMode(mode)
	slog.Info("iflow: approval mode changed", "mode", a.mode)
}

func (a *Agent) GetMode() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mode
}

func (a *Agent) CompressCommand() string { return "" }

func (a *Agent) ProjectMemoryFile() string {
	absDir, err := filepath.Abs(a.workDir)
	if err != nil {
		absDir = a.workDir
	}
	return filepath.Join(absDir, "AGENTS.md")
}

func (a *Agent) GlobalMemoryFile() string {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	iflowHome := os.Getenv("IFLOW_HOME")
	if iflowHome == "" {
		iflowHome = filepath.Join(homeDir, ".iflow")
	}
	return filepath.Join(iflowHome, "AGENTS.md")
}

func (a *Agent) AvailableModels(_ context.Context) []core.ModelOption {
	return []core.ModelOption{
		{Name: "kimi-k2", Desc: "Kimi K2"},
		{Name: "qwen3-coder", Desc: "Qwen3 Coder"},
		{Name: "deepseek-v3", Desc: "DeepSeek v3"},
	}
}

func (a *Agent) PermissionModes() []core.PermissionModeInfo {
	return []core.PermissionModeInfo{
		{Key: "default", Name: "Default", NameZh: "默认", Desc: "Ask permission for every action", DescZh: "每次操作都需确认"},
		{Key: "autoEdit", Name: "Auto Edit", NameZh: "自动编辑", Desc: "Auto-approve edits, ask for shell", DescZh: "自动允许编辑，Shell 需确认"},
		{Key: "yolo", Name: "YOLO", NameZh: "YOLO 模式", Desc: "Auto-approve all actions", DescZh: "全部自动通过"},
		{Key: "plan", Name: "Plan", NameZh: "计划模式", Desc: "Plan only, no execution", DescZh: "只规划不执行"},
	}
}
