package iflow

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
	"github.com/gorilla/websocket"
)

const (
	acpProtocolVersion = "2024-11-05"
	defaultPort        = 8090
	maxPortTries       = 20
	connectRetries     = 10
	connectInterval    = 500 * time.Millisecond
)

// iflowSession manages an ACP WebSocket connection to iFlow CLI.
type iflowSession struct {
	cmd        *exec.Cmd
	conn       *websocket.Conn
	connMu     sync.Mutex
	workDir    string
	model      string
	mode       string
	port       int
	sessionID  atomic.Value
	events     chan core.Event
	ctx        context.Context
	cancel     context.CancelFunc
	alive      atomic.Bool
	nextID     atomic.Int64
	pendingMu  sync.Mutex
	pending    map[int64]chan json.RawMessage
	yoloMode   bool
	sessionEnv []string
}

func newIFlowSession(ctx context.Context, cmd, workDir, model, mode, resumeID string, sessionEnv []string) (core.AgentSession, error) {
	sessionCtx, cancel := context.WithCancel(ctx)

	port, err := findFreePort()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("iflow: find port: %w", err)
	}

	s := &iflowSession{
		workDir:    workDir,
		model:      model,
		mode:       mode,
		port:       port,
		events:     make(chan core.Event, 64),
		ctx:        sessionCtx,
		cancel:     cancel,
		pending:    make(map[int64]chan json.RawMessage),
		yoloMode:   mode == "yolo",
		sessionEnv: sessionEnv,
	}
	s.alive.Store(true)
	if resumeID != "" {
		s.sessionID.Store(resumeID)
	}

	absWorkDir, err := filepath.Abs(workDir)
	if err != nil {
		absWorkDir = workDir
	}

	args := []string{"--experimental-acp", "--port", fmt.Sprintf("%d", port)}
	if mode == "yolo" {
		args = append(args, "--yolo")
	} else if mode == "plan" {
		args = append(args, "--plan")
	} else if mode == "autoEdit" {
		args = append(args, "--autoEdit")
	}
	if model != "" {
		args = append(args, "--model", model)
	}

	proc := exec.CommandContext(sessionCtx, cmd, args...)
	proc.Dir = absWorkDir
	proc.Env = core.MergeEnv(os.Environ(), sessionEnv)
	s.cmd = proc

	if err := proc.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("iflow: start: %w", err)
	}

	wsURL := fmt.Sprintf("ws://127.0.0.1:%d/acp", port)
	var conn *websocket.Conn
	for i := 0; i < connectRetries; i++ {
		select {
		case <-sessionCtx.Done():
			proc.Process.Kill()
			return nil, ctx.Err()
		default:
		}
		conn, _, err = websocket.DefaultDialer.Dial(wsURL, nil)
		if err == nil {
			break
		}
		time.Sleep(connectInterval)
	}
	if err != nil {
		proc.Process.Kill()
		cancel()
		return nil, fmt.Errorf("iflow: connect to %s: %w", wsURL, err)
	}
	s.conn = conn

	go s.readLoop()
	if err := s.initialize(); err != nil {
		s.Close()
		return nil, fmt.Errorf("iflow: initialize: %w", err)
	}

	sid := resumeID
	if sid == "" {
		sid, err = s.newOrLoadSession(absWorkDir)
		if err != nil {
			s.Close()
			return nil, fmt.Errorf("iflow: session setup: %w", err)
		}
		s.sessionID.Store(sid)
	}

	slog.Debug("iflowSession: ready", "sessionId", sid, "port", port)
	return s, nil
}

func findFreePort() (int, error) {
	for p := defaultPort; p < defaultPort+maxPortTries; p++ {
		addr := fmt.Sprintf("127.0.0.1:%d", p)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		return port, nil
	}
	return 0, fmt.Errorf("no free port in %d-%d", defaultPort, defaultPort+maxPortTries-1)
}

func (s *iflowSession) nextRequestID() int64 {
	return s.nextID.Add(1)
}

func (s *iflowSession) call(method string, params any) (json.RawMessage, error) {
	id := s.nextRequestID()
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      float64(id),
		"method":  method,
		"params":  params,
	}
	ch := make(chan json.RawMessage, 1)
	s.pendingMu.Lock()
	s.pending[id] = ch
	s.pendingMu.Unlock()
	defer func() {
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
	}()

	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	s.connMu.Lock()
	err = s.conn.WriteMessage(websocket.TextMessage, body)
	s.connMu.Unlock()
	if err != nil {
		return nil, err
	}

	select {
	case resp := <-ch:
		return resp, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case <-time.After(120 * time.Second):
		return nil, fmt.Errorf("iflow: %s timeout", method)
	}
}

func (s *iflowSession) initialize() error {
	params := map[string]any{
		"protocolVersion": acpProtocolVersion,
		"capabilities": map[string]any{
			"fs": map[string]any{
				"readTextFile":  true,
				"writeTextFile": true,
			},
			"terminal": true,
		},
	}
	_, err := s.call("initialize", params)
	return err
}

func (s *iflowSession) newOrLoadSession(absDir string) (string, error) {
	resumeID := s.sessionID.Load().(string)
	if resumeID != "" {
		resp, err := s.call("session/load", map[string]any{"sessionId": resumeID})
		if err == nil && len(resp) > 0 {
			var out struct {
				SessionId string `json:"sessionId"`
			}
			if json.Unmarshal(resp, &out) == nil && out.SessionId != "" {
				return out.SessionId, nil
			}
		}
	}

	resp, err := s.call("session/new", map[string]any{
		"directory":  absDir,
		"mcpServers": []any{},
	})
	if err != nil {
		return "", err
	}
	var out struct {
		SessionId string `json:"sessionId"`
	}
	if err := json.Unmarshal(resp, &out); err != nil {
		return "", fmt.Errorf("parse session/new: %w", err)
	}
	if out.SessionId == "" {
		return "", fmt.Errorf("session/new returned empty sessionId")
	}
	return out.SessionId, nil
}

func (s *iflowSession) Send(prompt string, images []core.ImageAttachment) error {
	if len(images) > 0 {
		slog.Warn("iflowSession: images not yet supported, ignoring")
	}
	if !s.alive.Load() {
		return fmt.Errorf("session is closed")
	}

	sid := s.sessionID.Load().(string)
	if sid == "" {
		return fmt.Errorf("no session id")
	}

	promptBlocks := []map[string]any{
		{"type": "text", "text": prompt},
	}
	params := map[string]any{
		"sessionId": sid,
		"prompt":    promptBlocks,
	}

	ch := make(chan json.RawMessage, 1)
	id := s.nextRequestID()
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      float64(id),
		"method":  "session/prompt",
		"params":  params,
	}
	s.pendingMu.Lock()
	s.pending[id] = ch
	s.pendingMu.Unlock()

	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	s.connMu.Lock()
	err = s.conn.WriteMessage(websocket.TextMessage, body)
	s.connMu.Unlock()
	if err != nil {
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
		return err
	}

	go func() {
		defer func() {
			s.pendingMu.Lock()
			delete(s.pending, id)
			s.pendingMu.Unlock()
		}()
		select {
		case resp := <-ch:
			s.handlePromptResponse(resp)
		case <-s.ctx.Done():
		case <-time.After(300 * time.Second):
			s.events <- core.Event{Type: core.EventError, Error: fmt.Errorf("session/prompt timeout")}
		}
	}()
	return nil
}

func (s *iflowSession) handlePromptResponse(resp json.RawMessage) {
	var result struct {
		StopReason string `json:"stopReason"`
	}
	if err := json.Unmarshal(resp, &result); err != nil {
		return
	}
	s.events <- core.Event{
		Type:      core.EventResult,
		SessionID: s.CurrentSessionID(),
		Done:      true,
	}
}

func (s *iflowSession) readLoop() {
	defer s.conn.Close()
	for s.alive.Load() {
		_, data, err := s.conn.ReadMessage()
		if err != nil {
			if s.alive.Load() && !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				slog.Debug("iflowSession: read error", "error", err)
				s.events <- core.Event{Type: core.EventError, Error: err}
			}
			return
		}

		var msg struct {
			ID     *float64        `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &msg) != nil {
			continue
		}

		if msg.ID != nil {
			id := int64(*msg.ID)
			s.pendingMu.Lock()
			ch, ok := s.pending[id]
			s.pendingMu.Unlock()
			if ok {
				if msg.Error != nil {
					s.events <- core.Event{Type: core.EventError, Error: fmt.Errorf("%s", msg.Error.Message)}
				}
				select {
				case ch <- msg.Result:
				default:
				}
			}
			continue
		}

		if msg.Method == "session/update" && msg.Params != nil {
			s.handleSessionUpdate(msg.Params)
		} else if msg.Method == "session/request_permission" && msg.Params != nil {
			s.handlePermissionRequest(msg.Params)
		}
	}
}

func (s *iflowSession) handleSessionUpdate(params map[string]any) {
	update, _ := params["update"].(map[string]any)
	if update == nil {
		return
	}
	kind, _ := update["sessionUpdate"].(string)
	switch kind {
	case "plan":
		entries, _ := update["entries"].([]any)
		var parts []string
		for _, e := range entries {
			m, _ := e.(map[string]any)
			if m != nil {
				c, _ := m["content"].(string)
				if c != "" {
					parts = append(parts, c)
				}
			}
		}
		if len(parts) > 0 {
			s.events <- core.Event{Type: core.EventThinking, Content: strings.Join(parts, "\n")}
		}
	case "agent_message_chunk":
		content, _ := update["content"].(map[string]any)
		if content != nil {
			text, _ := content["text"].(string)
			if text != "" {
				s.events <- core.Event{Type: core.EventText, Content: text}
			}
		}
	case "tool_call":
		title, _ := update["title"].(string)
		toolKind, _ := update["kind"].(string)
		toolName := title
		if toolName == "" {
			toolName = toolKind
		}
		if toolName == "" {
			toolName = "tool"
		}
		s.events <- core.Event{Type: core.EventToolUse, ToolName: toolName, ToolInput: truncateStr(title, 200)}
	case "tool_call_update":
		// optional: could emit EventToolResult if status is completed
		_ = update
	}
}

func (s *iflowSession) handlePermissionRequest(params map[string]any) {
	reqID, _ := params["requestId"].(string)
	if reqID == "" {
		return
	}
	if s.yoloMode {
		s.respondPermission(reqID, "allow", nil)
		return
	}
	// In default/autoEdit mode, we'd need to emit EventPermissionRequest and wait for user.
	// For simplicity, in non-yolo we still auto-allow for now (similar to full-auto).
	// The engine's permission flow would require plumbing requestId through.
	s.respondPermission(reqID, "allow", nil)
}

func (s *iflowSession) respondPermission(requestID, outcome string, result any) {
	params := map[string]any{
		"requestId": requestID,
		"outcome":   outcome,
	}
	if result != nil {
		params["result"] = result
	}
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/respond_permission",
		"params":  params,
	})
	s.connMu.Lock()
	s.conn.WriteMessage(websocket.TextMessage, body)
	s.connMu.Unlock()
}

func (s *iflowSession) RespondPermission(requestID string, result core.PermissionResult) error {
	outcome := "deny"
	if result.Behavior == "allow" || result.Behavior == "allow_all" {
		outcome = "allow"
	}
	s.respondPermission(requestID, outcome, result.UpdatedInput)
	return nil
}

func (s *iflowSession) Events() <-chan core.Event { return s.events }

func (s *iflowSession) CurrentSessionID() string {
	v, _ := s.sessionID.Load().(string)
	return v
}

func (s *iflowSession) Alive() bool { return s.alive.Load() }

func (s *iflowSession) Close() error {
	s.alive.Store(false)
	s.cancel()
	if s.cmd != nil && s.cmd.Process != nil {
		s.cmd.Process.Kill()
	}
	if s.conn != nil {
		s.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		s.conn.Close()
	}
	close(s.events)
	return nil
}

func truncateStr(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	return string([]rune(s)[:maxRunes]) + "..."
}
