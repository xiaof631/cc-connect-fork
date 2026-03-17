package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestStripLeadingImageMarkers(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "plain command",
			in:   "/list",
			want: "/list",
		},
		{
			name: "single image marker before command",
			in:   "[Image #1]\n/list",
			want: "/list",
		},
		{
			name: "multiple image markers before command",
			in:   " [Image #1] [Image #2]  /list ",
			want: "/list",
		},
		{
			name: "non matching content unchanged",
			in:   "look at [Image #1] later",
			want: "look at [Image #1] later",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := stripLeadingImageMarkers(tc.in)
			if got != tc.want {
				t.Fatalf("stripLeadingImageMarkers(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

type testAgent struct {
	sessions []AgentSessionInfo
	startID  string
	listErr  error
}

func (a *testAgent) Name() string { return "test-agent" }

func (a *testAgent) StartSession(context.Context, string) (AgentSession, error) {
	if a.startID == "" {
		return nil, nil
	}
	return &testAgentSession{id: a.startID}, nil
}

func (a *testAgent) ListSessions(context.Context) ([]AgentSessionInfo, error) {
	return a.sessions, a.listErr
}

func (a *testAgent) Stop() error { return nil }

type testAgentSession struct {
	id string
}

func (s *testAgentSession) Send(string, []ImageAttachment) error { return nil }

func (s *testAgentSession) RespondPermission(string, PermissionResult) error { return nil }

func (s *testAgentSession) Events() <-chan Event {
	ch := make(chan Event)
	return ch
}

func (s *testAgentSession) CurrentSessionID() string { return s.id }

func (s *testAgentSession) Alive() bool { return true }

func (s *testAgentSession) Close() error { return nil }

type testPlatform struct {
	replies []string
}

func (p *testPlatform) Name() string { return "test" }

func (p *testPlatform) Start(MessageHandler) error { return nil }

func (p *testPlatform) Reply(_ context.Context, _ any, content string) error {
	p.replies = append(p.replies, content)
	return nil
}

func (p *testPlatform) Send(_ context.Context, _ any, content string) error {
	p.replies = append(p.replies, content)
	return nil
}

func (p *testPlatform) Stop() error { return nil }

func TestCmdListIncludesLocalNewSession(t *testing.T) {
	agent := &testAgent{}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"draft"})
	platform.replies = nil

	engine.cmdList(platform, msg)

	if len(platform.replies) != 1 {
		t.Fatalf("expected 1 reply, got %d", len(platform.replies))
	}
	reply := platform.replies[0]
	if strings.Contains(reply, "No sessions found for this project.") {
		t.Fatalf("expected local session to be listed, got %q", reply)
	}
	if !strings.Contains(reply, "draft") {
		t.Fatalf("expected reply to include local session name, got %q", reply)
	}
	if !strings.Contains(reply, "local/new") {
		t.Fatalf("expected reply to mark local pending session, got %q", reply)
	}
}

func TestCmdListFallsBackToLocalSessionsWhenAgentListingFails(t *testing.T) {
	agent := &testAgent{listErr: errors.New("backend unavailable")}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"draft"})
	platform.replies = nil

	engine.cmdList(platform, msg)

	if len(platform.replies) != 1 {
		t.Fatalf("expected 1 reply, got %d", len(platform.replies))
	}
	reply := platform.replies[0]
	if !strings.Contains(reply, "draft") {
		t.Fatalf("expected local session to still be listed, got %q", reply)
	}
	if !strings.Contains(reply, "backend session list unavailable") {
		t.Fatalf("expected backend warning in reply, got %q", reply)
	}
}

func TestCmdNewInitializesBackendSessionWhenAvailable(t *testing.T) {
	agent := &testAgent{startID: "agent-live-1"}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"draft"})

	localSessions := engine.sessions.ListSessions(msg.SessionKey)
	if len(localSessions) != 1 {
		t.Fatalf("expected 1 local session, got %d", len(localSessions))
	}
	if got := localSessions[0].AgentSessionID; got != "agent-live-1" {
		t.Fatalf("expected backend session id to be initialized, got %q", got)
	}
}

func TestCmdSwitchSupportsLocalSessionID(t *testing.T) {
	agent := &testAgent{}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"first"})
	engine.cmdNew(platform, msg, []string{"second"})

	localSessions := engine.sessions.ListSessions(msg.SessionKey)
	if len(localSessions) != 2 {
		t.Fatalf("expected 2 local sessions, got %d", len(localSessions))
	}

	engine.cmdSwitch(platform, msg, []string{localSessions[0].ID})

	if got := engine.sessions.ActiveSessionID(msg.SessionKey); got != localSessions[0].ID {
		t.Fatalf("expected active session %q, got %q", localSessions[0].ID, got)
	}
	if last := platform.replies[len(platform.replies)-1]; !strings.Contains(last, "first") {
		t.Fatalf("expected switch reply to mention target session, got %q", last)
	}
}

func TestCmdSwitchAgentIDReusesExistingLocalSession(t *testing.T) {
	agent := &testAgent{
		sessions: []AgentSessionInfo{
			{ID: "agent-1234567890", Summary: "backend", MessageCount: 4, ModifiedAt: time.Now()},
		},
	}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"cached"})
	engine.sessions.ListSessions(msg.SessionKey)[0].AgentSessionID = "agent-1234567890"

	engine.cmdNew(platform, msg, []string{"other"})
	localSessions := engine.sessions.ListSessions(msg.SessionKey)
	if len(localSessions) != 2 {
		t.Fatalf("expected 2 local sessions, got %d", len(localSessions))
	}

	engine.cmdSwitch(platform, msg, []string{"agent-123"})

	if got := engine.sessions.ActiveSessionID(msg.SessionKey); got != localSessions[0].ID {
		t.Fatalf("expected active session to reuse cached local session %q, got %q", localSessions[0].ID, got)
	}
}

func TestCmdSwitchAgentIDCreatesLocalSessionWithoutOverwritingActiveDraft(t *testing.T) {
	agent := &testAgent{
		sessions: []AgentSessionInfo{
			{ID: "agent-1234567890", Summary: "backend", MessageCount: 4, ModifiedAt: time.Now()},
		},
	}
	platform := &testPlatform{}
	engine := NewEngine("workspace", agent, []Platform{platform}, "", LangEnglish)
	msg := &Message{SessionKey: "feishu:chat:user", ReplyCtx: "ctx"}

	engine.cmdNew(platform, msg, []string{"draft"})
	original := engine.sessions.ListSessions(msg.SessionKey)[0]
	original.AddHistory("user", "keep me")

	engine.cmdSwitch(platform, msg, []string{"agent-123"})

	localSessions := engine.sessions.ListSessions(msg.SessionKey)
	if len(localSessions) != 2 {
		t.Fatalf("expected 2 local sessions after switch, got %d", len(localSessions))
	}
	if got := localSessions[0].Name; got != "draft" {
		t.Fatalf("expected original draft session name to stay intact, got %q", got)
	}
	if got := len(localSessions[0].History); got != 1 {
		t.Fatalf("expected original draft history to stay intact, got %d entries", got)
	}
	if got := engine.sessions.ActiveSessionID(msg.SessionKey); got != localSessions[1].ID {
		t.Fatalf("expected newly linked remote session to become active, got %q", got)
	}
	if got := localSessions[1].AgentSessionID; got != "agent-1234567890" {
		t.Fatalf("expected new local session to link remote session, got %q", got)
	}
}

func TestCollectListedSessionsSortsActiveFirstThenRecent(t *testing.T) {
	agent := &testAgent{
		sessions: []AgentSessionInfo{
			{ID: "agent-new", Summary: "newer remote", MessageCount: 3, ModifiedAt: time.Now()},
		},
	}
	engine := NewEngine("workspace", agent, nil, "", LangEnglish)
	sessionKey := "feishu:chat:user"

	older := engine.sessions.NewSession(sessionKey, "older local")
	older.UpdatedAt = time.Now().Add(-2 * time.Hour)

	active := engine.sessions.NewSession(sessionKey, "active local")
	active.UpdatedAt = time.Now().Add(-1 * time.Hour)

	entries := engine.collectListedSessions(sessionKey, agent.sessions)
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}
	if entries[0].switchID != active.ID || !entries[0].active {
		t.Fatalf("expected active local session first, got %+v", entries[0])
	}
	if entries[1].switchID != "agent-new" {
		t.Fatalf("expected newer remote session second, got %+v", entries[1])
	}
	if entries[2].switchID != older.ID {
		t.Fatalf("expected oldest local session last, got %+v", entries[2])
	}
}
