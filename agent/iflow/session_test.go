package iflow

import (
	"encoding/json"
	"testing"
	"time"
)

func TestCurrentSessionIDZeroValueIsSafe(t *testing.T) {
	s := &iflowSession{}
	if got := s.CurrentSessionID(); got != "" {
		t.Fatalf("CurrentSessionID() = %q, want empty string", got)
	}
}

func TestSendWithoutSessionIDReturnsError(t *testing.T) {
	s := &iflowSession{}
	s.alive.Store(true)

	err := s.Send("hello", nil)
	if err == nil {
		t.Fatal("Send() error = nil, want non-nil")
	}
	if err.Error() != "no session id" {
		t.Fatalf("Send() error = %q, want %q", err.Error(), "no session id")
	}
}

func TestInitializeParamsMatchACPShape(t *testing.T) {
	params := initializeParams()

	if got := params["protocolVersion"]; got != acpProtocolVersion {
		t.Fatalf("protocolVersion = %#v, want %d", got, acpProtocolVersion)
	}

	clientCaps, ok := params["clientCapabilities"].(map[string]any)
	if !ok {
		t.Fatalf("clientCapabilities missing or wrong type: %#v", params["clientCapabilities"])
	}
	if got := clientCaps["terminal"]; got != true {
		t.Fatalf("terminal = %#v, want true", got)
	}
	fsCaps, ok := clientCaps["fs"].(map[string]any)
	if !ok {
		t.Fatalf("fs capabilities missing or wrong type: %#v", clientCaps["fs"])
	}
	if fsCaps["readTextFile"] != true || fsCaps["writeTextFile"] != true {
		t.Fatalf("fs capabilities = %#v, want read/write true", fsCaps)
	}
}

func TestSessionParamsMatchACPShape(t *testing.T) {
	loadParams := sessionLoadParams("/tmp/work", "sess-1")
	if got := loadParams["cwd"]; got != "/tmp/work" {
		t.Fatalf("load cwd = %#v, want /tmp/work", got)
	}
	if got := loadParams["sessionId"]; got != "sess-1" {
		t.Fatalf("load sessionId = %#v, want sess-1", got)
	}
	if _, ok := loadParams["mcpServers"].([]any); !ok {
		t.Fatalf("load mcpServers has wrong type: %#v", loadParams["mcpServers"])
	}

	newParams := sessionNewParams("/tmp/work")
	if got := newParams["cwd"]; got != "/tmp/work" {
		t.Fatalf("new cwd = %#v, want /tmp/work", got)
	}
	if _, ok := newParams["mcpServers"].([]any); !ok {
		t.Fatalf("new mcpServers has wrong type: %#v", newParams["mcpServers"])
	}
	if _, ok := newParams["directory"]; ok {
		t.Fatalf("new params unexpectedly contain legacy directory key: %#v", newParams)
	}
}

func TestParseSessionIDResponse(t *testing.T) {
	sid, err := parseSessionIDResponse("session/new", json.RawMessage(`{"sessionId":"abc-123"}`))
	if err != nil {
		t.Fatalf("parseSessionIDResponse() error = %v", err)
	}
	if sid != "abc-123" {
		t.Fatalf("session id = %q, want %q", sid, "abc-123")
	}
}

func TestParseSessionIDResponseErrorsOnEmptyOrInvalidJSON(t *testing.T) {
	if _, err := parseSessionIDResponse("session/new", json.RawMessage(``)); err == nil {
		t.Fatal("expected invalid JSON error for empty response")
	}
	if _, err := parseSessionIDResponse("session/new", json.RawMessage(`{"sessionId":""}`)); err == nil {
		t.Fatal("expected empty sessionId error")
	}
}

func TestFormatRPCErrorIncludesDetails(t *testing.T) {
	err := formatRPCError(&rpcError{
		Message: "Invalid request",
		Data:    json.RawMessage(`{"details":"bad payload"}`),
	})
	if err == nil {
		t.Fatal("formatRPCError() = nil, want non-nil")
	}
	if got := err.Error(); got != "Invalid request: bad payload" {
		t.Fatalf("formatRPCError() = %q, want %q", got, "Invalid request: bad payload")
	}
}

func TestPromptActivityLifecycle(t *testing.T) {
	s := &iflowSession{}

	if s.promptTimedOut(1, time.Now().Add(promptIdleTimeout+time.Second)) {
		t.Fatal("promptTimedOut() = true for inactive prompt, want false")
	}

	s.startPrompt(7)
	if s.promptID != 7 {
		t.Fatalf("promptID = %d, want 7", s.promptID)
	}
	if s.promptSeen.IsZero() {
		t.Fatal("promptSeen was not initialized")
	}

	seen := s.promptSeen
	time.Sleep(10 * time.Millisecond)
	s.touchActivePrompt()
	if !s.promptSeen.After(seen) {
		t.Fatal("touchActivePrompt() did not refresh promptSeen")
	}

	s.clearPrompt(7)
	if s.promptID != 0 {
		t.Fatalf("promptID = %d after clear, want 0", s.promptID)
	}
	if !s.promptSeen.IsZero() {
		t.Fatal("promptSeen should be reset after clear")
	}
}

func TestPromptTimedOutUsesIdleDeadline(t *testing.T) {
	s := &iflowSession{}
	s.startPrompt(3)
	s.promptSeen = time.Now().Add(-promptIdleTimeout - time.Second)

	if !s.promptTimedOut(3, time.Now()) {
		t.Fatal("promptTimedOut() = false, want true")
	}

	s.touchPrompt(3)
	if s.promptTimedOut(3, time.Now()) {
		t.Fatal("promptTimedOut() = true after touch, want false")
	}

	if s.promptTimedOut(99, time.Now().Add(promptIdleTimeout+time.Second)) {
		t.Fatal("promptTimedOut() = true for mismatched prompt id, want false")
	}
}
