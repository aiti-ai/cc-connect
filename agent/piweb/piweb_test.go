package piweb

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// fakeAcpServer is a minimal ACP server speaking newline-delimited JSON-RPC
// over a real Unix socket. It answers initialize/session/new/session/load
// and can push session/update notifications, exercising the same wire
// behavior as pi-web's aiti-channels ACP server.
type fakeAcpServer struct {
	listener net.Listener
	// onNotify, when set, observes every notification method the server receives.
	onNotify func(method string)

	mu          sync.Mutex
	conns       []net.Conn
	connSeq     int // per-connection session id sequence (concurrent-session tests)
	configCalls []string
	queueCalls  []string
	// queue is the payload every _pi/queue call answers with; tests override it.
	queue map[string]any
}

func startFakeAcpServer(t *testing.T) *fakeAcpServer {
	t.Helper()
	return startFakeAcpServerWithNotify(t, nil)
}

func startFakeAcpServerWithNotify(t *testing.T, onNotify func(method string)) *fakeAcpServer {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("chmod socket dir: %v", err)
	}
	sock := filepath.Join(dir, "test.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	// Go creates the socket with the process umask; pi-web creates its ACP
	// socket 0600, so mirror that in the fixture.
	if err := os.Chmod(sock, 0o600); err != nil {
		t.Fatalf("chmod unix socket: %v", err)
	}
	return startFakeAcpServerOnWithNotify(t, ln, onNotify)
}

// startFakeAcpServerOnTCP starts the same protocol surface on a loopback TCP
// listener (random port) — the transport usable on Windows, where the real
// pi-web ACP server serves a named pipe via TCP bridging.
func startFakeAcpServerOnTCP(t *testing.T) *fakeAcpServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	return startFakeAcpServerOnWithNotify(t, ln, nil)
}

func startFakeAcpServerOnWithNotify(t *testing.T, ln net.Listener, onNotify func(method string)) *fakeAcpServer {
	t.Helper()
	s := &fakeAcpServer{listener: ln, onNotify: onNotify}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, conn)
			s.mu.Unlock()
			go s.serve(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *fakeAcpServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	enc := json.NewEncoder(conn)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(line, &req) != nil || req.Method == "" {
			continue
		}
		if req.ID == nil && s.onNotify != nil {
			s.onNotify(req.Method)
		}
		switch req.Method {
		case "initialize":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"protocolVersion":   1,
					"agentCapabilities": map[string]any{"loadSession": true, "sessionCapabilities": map[string]any{"list": map[string]any{}}},
					"_meta": map[string]any{"pi": map[string]any{
						"version":        1,
						"models":         []any{map[string]any{"value": "prov-a/model-1", "name": "Model One"}, map[string]any{"value": "prov-b/model-2", "name": "Model Two"}},
						"thinkingLevels": []string{"off", "low", "high"},
						"defaults":       map[string]any{"model": "prov-a/model-1", "thinkingLevel": "high"},
					}},
				},
			})
		case "session/load":
			// stale id (registry lost / session gone) → error; agent/acp should fall back to session/new and self-heal
			if strings.Contains(string(line), "acp-stale") {
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0", "id": req.ID,
					"error": map[string]any{"code": -32000, "message": "unknown session: acp-stale"},
				})
				continue
			}
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"sessionId": "acp-test-1234"},
			})
		case "session/new":
			// assign a distinct sessionId per connection (the first connection keeps acp-test-1234 for compat with existing cases)
			s.mu.Lock()
			s.connSeq++
			sid := fmt.Sprintf("acp-test-%d", 1233+s.connSeq)
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"sessionId": sid},
			})
		case "session/list":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"sessions": []any{
					map[string]any{"sessionId": "pi-sess-1", "cwd": "/tmp/wd", "title": "First session", "updatedAt": "2026-11-29T10:00:00Z", "messageCount": 7},
					map[string]any{"sessionId": "pi-sess-2", "cwd": "/tmp/other", "title": "Other project", "updatedAt": "2026-11-29T11:00:00Z"},
				}},
			})
		case "session/set_config_option":
			s.mu.Lock()
			s.configCalls = append(s.configCalls, string(line))
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"configOptions": []any{}},
			})
		case "_pi/history":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"messages": []any{
					map[string]any{"role": "user", "text": "hello"},
					map[string]any{"role": "assistant", "text": "hi there"},
				}},
			})
		case "_pi/skills":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"skills": []any{map[string]any{"name": "demo-skill", "description": "does demo things"}}},
			})
		case "_pi/memory":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"global": "/home/u/.pi/agent/AGENTS.md", "project": "/tmp/wd/AGENTS.md"},
			})
		case "_pi/queue":
			s.mu.Lock()
			s.queueCalls = append(s.queueCalls, string(line))
			q := s.queue
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": q,
			})
		default:
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"error": map[string]any{"code": -32601, "message": "not implemented"},
			})
		}
	}
}

// pushUpdateTo sends a session/update carrying the given sessionId only over
// the connection whose session/new returned that id (targeted push).
func (s *fakeAcpServer) pushUpdateTo(t *testing.T, sid string, update map[string]any) {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": sid,
			"update":    update,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := 0
	if strings.HasSuffix(sid, "1235") {
		idx = 1
	} else if strings.HasSuffix(sid, "1236") {
		idx = 2
	}
	if idx < len(s.conns) {
		if _, err := s.conns[idx].Write(append(b, '\n')); err != nil {
			t.Fatalf("push update: %v", err)
		}
	}
}

// pushUpdate sends a session/update notification over every served
// connection (there is exactly one in these tests).
func (s *fakeAcpServer) pushUpdate(t *testing.T, update map[string]any) {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": "acp-test-1234",
			"update":    update,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		if _, err := c.Write(append(b, '\n')); err != nil {
			t.Fatalf("push update: %v", err)
		}
	}
}

func TestNew_RequiresSocket(t *testing.T) {
	if _, err := New(map[string]any{"work_dir": t.TempDir()}); err == nil {
		t.Fatal("New without socket should fail")
	} else if !strings.Contains(err.Error(), "socket") {
		t.Fatalf("error should mention socket, got: %v", err)
	}
	a, err := New(map[string]any{"socket": "/nonexistent.sock", "work_dir": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if a.Name() != "piweb" {
		t.Fatalf("Name = %q, want piweb", a.Name())
	}
}

func TestNew_RequiresWorkDir(t *testing.T) {
	if _, err := New(map[string]any{"socket": "/nonexistent.sock"}); err == nil {
		t.Fatal("New without work_dir should fail")
	} else if !strings.Contains(err.Error(), "work_dir") {
		t.Fatalf("error should mention work_dir, got: %v", err)
	}
	if _, err := New(map[string]any{"socket": "/nonexistent.sock", "work_dir": "   "}); err == nil {
		t.Fatal("New with blank work_dir should fail")
	}
}

func TestNew_ExpandsTildeSocket(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	for _, tc := range []struct{ in, want string }{
		{"~/.pi/web/data/aiti-channels/cache/acp/default.sock", filepath.Join(home, ".pi/web/data/aiti-channels/cache/acp/default.sock")},
		{"~", home},
		{"/abs/pi.sock", "/abs/pi.sock"},
		{"tcp://127.0.0.1:9375", "tcp://127.0.0.1:9375"},
	} {
		a, err := New(map[string]any{"socket": tc.in, "work_dir": t.TempDir()})
		if err != nil {
			t.Fatalf("New(socket=%q): %v", tc.in, err)
		}
		if got := a.(*Agent).socket; got != tc.want {
			t.Errorf("socket for %q = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestNew_DisplayNameDefault(t *testing.T) {
	a, _ := New(map[string]any{"socket": "/nonexistent.sock", "work_dir": t.TempDir()})
	if got := a.(*Agent).CLIDisplayName(); got != "pi-web" {
		t.Fatalf("CLIDisplayName = %q, want pi-web", got)
	}
}

func TestWorkspaceAgentOptions(t *testing.T) {
	a, err := New(map[string]any{
		"socket":       "/tmp/pi.sock",
		"work_dir":     t.TempDir(),
		"display_name": "pi-web 会话",
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotter, ok := a.(core.WorkspaceAgentOptionSnapshotter)
	if !ok {
		t.Fatal("agent does not implement WorkspaceAgentOptionSnapshotter")
	}
	opts := snapshotter.WorkspaceAgentOptions()
	if got, _ := opts["socket"].(string); got != "/tmp/pi.sock" {
		t.Fatalf("socket = %q", got)
	}
	if got, _ := opts["display_name"].(string); got != "pi-web 会话" {
		t.Fatalf("display_name = %q", got)
	}
	if _, ok := opts["work_dir"]; ok {
		t.Fatal("work_dir must not be in the snapshot (engine owns it)")
	}
}

// TestWorkDirAndStop covers the WorkDirSwitcher surface and Stop no-op.
func TestWorkDirAndStop(t *testing.T) {
	a, _ := New(map[string]any{"socket": "/tmp/pi.sock", "work_dir": "/tmp/wd-a"})
	agent := a.(*Agent)
	if got := agent.GetWorkDir(); got != "/tmp/wd-a" {
		t.Fatalf("GetWorkDir = %q, want /tmp/wd-a", got)
	}
	agent.SetWorkDir("/tmp/wd-b")
	if got := agent.GetWorkDir(); got != "/tmp/wd-b" {
		t.Fatalf("GetWorkDir after SetWorkDir = %q", got)
	}
	if err := a.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestStartSession_DialFail verifies the error mentions the socket path so
// the IM user can tell pi-web is not running.
func TestStartSession_DialFail(t *testing.T) {
	a, _ := New(map[string]any{"socket": filepath.Join(t.TempDir(), "missing.sock"), "work_dir": t.TempDir()})
	if _, err := a.StartSession(context.Background(), ""); err == nil {
		t.Fatal("StartSession on missing socket should fail")
	} else if !strings.Contains(err.Error(), "missing.sock") {
		t.Fatalf("error should mention socket path, got: %v", err)
	}
}

// TestStartSession_TcpDialFail verifies the tcp:// transport dials TCP: an
// unreachable address fails, and the error keeps the pi-web context so the
// IM user can tell the remote side is down.
func TestStartSession_TcpDialFail(t *testing.T) {
	a, _ := New(map[string]any{"socket": "tcp://127.0.0.1:1", "work_dir": t.TempDir()})
	_, err := a.StartSession(context.Background(), "")
	if err == nil {
		t.Fatal("StartSession on unreachable tcp address should fail")
	}
	if !strings.Contains(err.Error(), "tcp://127.0.0.1:1") {
		t.Fatalf("error should mention the tcp address, got: %v", err)
	}
}

// TestStartSession_TcpFullFlow exercises the full handshake over the tcp://
// transport (loopback, random port) — the path usable on Windows, where the
// real pi-web ACP server serves a named pipe that Go cannot dial directly.
func TestStartSession_TcpFullFlow(t *testing.T) {
	srv := startFakeAcpServerOnTCP(t)

	a, err := New(map[string]any{"socket": "tcp://" + srv.listener.Addr().String(), "work_dir": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if got := sess.CurrentSessionID(); got != "acp-test-1234" {
		t.Fatalf("CurrentSessionID = %q, want acp-test-1234", got)
	}
	if !sess.Alive() {
		t.Fatal("session should be alive after handshake")
	}

	srv.pushUpdate(t, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": "hello over tcp"},
	})
	select {
	case ev := <-sess.Events():
		if ev.Type != core.EventText {
			t.Fatalf("event type = %q, want %q", ev.Type, core.EventText)
		}
		if ev.Content != "hello over tcp" {
			t.Fatalf("event content = %q", ev.Content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for session/update over tcp")
	}
}

// TestParseSocket pins the tcp:// prefix dispatch and the default unix
// passthrough.
func TestParseSocket(t *testing.T) {
	cases := []struct {
		in      string
		network string
		addr    string
	}{
		{"~/.pi/web/data/aiti-channels/cache/acp/default.sock", "unix", "~/.pi/web/data/aiti-channels/cache/acp/default.sock"},
		{"tcp://127.0.0.1:9375", "tcp", "127.0.0.1:9375"},
		{"tcp://localhost:29310", "tcp", "localhost:29310"},
	}
	for _, c := range cases {
		network, addr := parseSocket(c.in)
		if network != c.network || addr != c.addr {
			t.Errorf("parseSocket(%q) = (%q, %q), want (%q, %q)", c.in, network, addr, c.network, c.addr)
		}
	}
}

// TestStartSession_FullFlow dials a fake ACP server over a real Unix socket:
// the handshake reuses agent/acp (session id comes back), a pushed
// session/update flows out as a core.Event, and Close tears the conn down.
func TestStartSession_FullFlow(t *testing.T) {
	srv := startFakeAcpServer(t)

	a, err := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	if got := sess.CurrentSessionID(); got != "acp-test-1234" {
		t.Fatalf("CurrentSessionID = %q, want acp-test-1234", got)
	}
	if !sess.Alive() {
		t.Fatal("session should be alive after handshake")
	}

	srv.pushUpdate(t, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": "hello from pi-web"},
	})
	select {
	case ev := <-sess.Events():
		if ev.Type != core.EventText {
			t.Fatalf("event type = %q, want %q", ev.Type, core.EventText)
		}
		if ev.Content != "hello from pi-web" {
			t.Fatalf("event content = %q", ev.Content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for session/update to surface as core.Event")
	}

	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if sess.Alive() {
		t.Fatal("session should not be alive after Close")
	}
}

// TestStartSession_StaleIDFails: a persisted session id the backend no longer
// knows must FAIL instead of silently opening a brand-new session — an empty
// shell under the same id would look like the user switched conversations.
// (The engine then reports it and starts a fresh session explicitly.)
func TestStartSession_StaleIDFails(t *testing.T) {
	srv := startFakeAcpServer(t)
	a, _ := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
	sess, err := a.StartSession(context.Background(), "acp-stale")
	if err == nil {
		_ = sess.Close()
		t.Fatal("StartSession with stale id must fail (no silent empty shell)")
	}
	if !strings.Contains(err.Error(), "acp-stale") {
		t.Fatalf("error should name the session, got: %v", err)
	}
}

// TestStartSession_CtxCancelClosesConn: canceling the parent context without
// Close must end the session (the ctx watcher closes the conn, unblocking the
// read loop) — mirrors CommandContext auto-kill on the spawn path.
func TestStartSession_CtxCancelClosesConn(t *testing.T) {
	srv := startFakeAcpServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	a, _ := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
	sess, err := a.StartSession(ctx, "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if !sess.Alive() {
		t.Fatal("session should start alive")
	}
	cancel()
	deadline := time.After(3 * time.Second)
	for sess.Alive() {
		select {
		case <-deadline:
			t.Fatal("session still alive 3s after ctx cancel")
		case <-time.After(10 * time.Millisecond):
		}
	}
	_ = sess.Close()
}

// TestConcurrentSessions_Isolation: two simultaneous sessions (two socket
// connections, two distinct pi sessions) must not cross-stream — each
// connection's updates surface only on its own session's event channel.
// This mirrors two IM chats being served in parallel by one piweb agent.
func TestConcurrentSessions_Isolation(t *testing.T) {
	srv := startFakeAcpServer(t)
	newAgent := func() (core.AgentSession, error) {
		a, _ := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
		return a.StartSession(context.Background(), "")
	}
	sessA, err := newAgent()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sessA.Close() }()
	sessB, err := newAgent()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sessB.Close() }()

	idA, idB := sessA.CurrentSessionID(), sessB.CurrentSessionID()
	if idA == "" || idB == "" || idA == idB {
		t.Fatalf("session ids must be distinct and non-empty: %q vs %q", idA, idB)
	}

	// 服务端向两个连接分别推送不同文本
	srv.pushUpdateTo(t, idA, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": "from-A"},
	})
	srv.pushUpdateTo(t, idB, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": "from-B"},
	})

	readText := func(sess core.AgentSession, tag string) string {
		t.Helper()
		deadline := time.After(3 * time.Second)
		var text string
		for {
			select {
			case ev := <-sess.Events():
				if ev.Type == core.EventText {
					text += ev.Content
					if text != "" {
						return text
					}
				}
			case <-deadline:
				t.Fatalf("[%s] timed out waiting for its own update", tag)
			}
		}
	}
	textA := readText(sessA, "A")
	textB := readText(sessB, "B")
	if textA != "from-A" {
		t.Fatalf("session A got %q, want from-A (cross-stream!)", textA)
	}
	if textB != "from-B" {
		t.Fatalf("session B got %q, want from-B (cross-stream!)", textB)
	}
}

// TestCancelTurn_Notification verifies /stop surfaces as a session/cancel
// notification on the socket (pi-web side aborts the run, session stays up).
func TestCancelTurn_Notification(t *testing.T) {
	// Record notifications received by the server. onNotify is installed
	// before the accept/serve goroutines start (no test-vs-server race).
	gotCancel := make(chan string, 1)
	srv := startFakeAcpServerWithNotify(t, func(method string) {
		if method == "session/cancel" {
			gotCancel <- method
		}
	})

	a, _ := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	canceler, ok := sess.(interface{ CancelTurn() error })
	if !ok {
		t.Fatal("session does not implement CancelTurn")
	}
	if err := canceler.CancelTurn(); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	select {
	case <-gotCancel:
		// notification reached the server
	case <-time.After(3 * time.Second):
		t.Fatal("session/cancel notification not received by server")
	}
	// Session must survive a cancel (it's not a Close).
	if !sess.Alive() {
		t.Fatal("session should stay alive after CancelTurn")
	}
}

// TestStartSession_Resume passes a previous session id; agent/acp turns it
// into a session/load which the fake server answers with the same id.
func TestStartSession_Resume(t *testing.T) {
	srv := startFakeAcpServer(t)
	a, _ := New(map[string]any{"socket": srv.listener.Addr().String(), "work_dir": t.TempDir()})
	sess, err := a.StartSession(context.Background(), "acp-prev-session")
	if err != nil {
		t.Fatalf("StartSession resume: %v", err)
	}
	defer func() { _ = sess.Close() }()
	if got := sess.CurrentSessionID(); got != "acp-test-1234" {
		t.Fatalf("CurrentSessionID = %q, want acp-test-1234", got)
	}
}

// TestIntegration_PiWebSocket_Resume resumes a previously created session
// (PIWEB_SMOKE_RESUME=<acpSessionId>): session/load must return the same id,
// proving cc-connect's persisted session id round-trips through pi-web's
// aiti-channels registry (reattach).
func TestIntegration_PiWebSocket_Resume(t *testing.T) {
	sid := os.Getenv("PIWEB_SMOKE_RESUME")
	if sid == "" {
		t.Skip("PIWEB_SMOKE_RESUME not set; skipping live resume")
	}
	sock := os.Getenv("PIWEB_SMOKE_SOCKET")
	if sock == "" {
		t.Skip("PIWEB_SMOKE_SOCKET not set")
	}
	cwd := os.Getenv("PIWEB_SMOKE_CWD")
	if cwd == "" {
		cwd = t.TempDir()
	}
	a, _ := New(map[string]any{"socket": sock, "work_dir": cwd})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sess, err := a.StartSession(ctx, sid)
	if err != nil {
		t.Fatalf("StartSession(resume): %v", err)
	}
	defer func() { _ = sess.Close() }()
	if got := sess.CurrentSessionID(); got != sid {
		t.Fatalf("resume returned %q, want original %q", got, sid)
	}
	t.Logf("resumed pi-web ACP session: %s", sid)

	// Optional: prove the reopened session is interactive, not just mounted.
	if os.Getenv("PIWEB_SMOKE_RESUME_PROMPT") != "" {
		if err := sess.Send("只回复两个字符：在", "resume-test", nil, nil); err != nil {
			t.Fatalf("Send on resumed session: %v", err)
		}
		var text strings.Builder
		deadline := time.After(60 * time.Second)
		for {
			select {
			case ev, ok := <-sess.Events():
				if !ok {
					if text.Len() > 0 {
						t.Logf("reply on resumed session: %s", text.String())
						return
					}
					t.Fatal("events closed before text")
				}
				switch ev.Type {
				case core.EventText:
					text.WriteString(ev.Content)
				case core.EventError:
					t.Fatalf("agent error: %v", ev.Error)
				case core.EventResult:
					if text.Len() == 0 {
						t.Fatal("resumed session replied empty")
					}
					t.Logf("reply on resumed session: %s", text.String())
					return
				}
			case <-deadline:
				t.Fatalf("timed out (got %q)", text.String())
			}
		}
	}
}

// TestIntegration_PiWebSocket runs a full prompt round-trip against a live
// pi-web ACP server (aiti-channels extension): dial → handshake → prompt →
// streamed text events. Skipped unless PIWEB_SMOKE_SOCKET is set to the
// socket path (e.g. ~/.pi/web/data/aiti-channels/config/acp/default.sock),
// so unit runs stay hermetic. Creates a real pi-web session.
func TestIntegration_PiWebSocket(t *testing.T) {
	sock := os.Getenv("PIWEB_SMOKE_SOCKET")
	if sock == "" {
		t.Skip("PIWEB_SMOKE_SOCKET not set; skipping live pi-web round-trip")
	}
	cwd := os.Getenv("PIWEB_SMOKE_CWD")
	if cwd == "" {
		cwd = t.TempDir()
	}
	a, err := New(map[string]any{"socket": sock, "work_dir": cwd})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sess, err := a.StartSession(ctx, "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	t.Logf("pi-web ACP session established: %s", sess.CurrentSessionID())

	if err := sess.Send("只回复两个字符：pong", "integration-test", nil, nil); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var text strings.Builder
	deadline := time.After(80 * time.Second)
	for {
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				// channel closed after turn end (aggregated); fall through to done check
				if text.Len() > 0 {
					t.Logf("reply: %s", text.String())
					return
				}
				t.Fatal("events channel closed before any text")
			}
			switch ev.Type {
			case core.EventText:
				text.WriteString(ev.Content)
			case core.EventError:
				t.Fatalf("agent error: %v", ev.Error)
			case core.EventResult:
				if text.Len() == 0 {
					t.Fatal("turn finished with empty reply")
				}
				t.Logf("reply: %s", text.String())
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for reply (got %q)", text.String())
		}
	}
}

// --- pi-web over-ACP capabilities (no filesystem on the Go side) -----------

func newTestAgent(t *testing.T, srv *fakeAcpServer, workDir string) *Agent {
	t.Helper()
	a, err := New(map[string]any{"socket": srv.listener.Addr().String()[:0] + socketPathOf(srv), "work_dir": workDir})
	if err != nil {
		t.Fatal(err)
	}
	return a.(*Agent)
}

func socketPathOf(srv *fakeAcpServer) string {
	if addr, ok := srv.listener.Addr().(*net.UnixAddr); ok {
		return addr.Name
	}
	return "tcp://" + srv.listener.Addr().String()
}

func TestListSessions_OverAcp(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	got, err := a.ListSessions(context.Background())
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d sessions, want 1 (cwd filter)", len(got))
	}
	if got[0].ID != "pi-sess-1" || got[0].MessageCount != 7 || got[0].Summary != "First session" {
		t.Fatalf("unexpected session: %+v", got[0])
	}
	if got[0].ModifiedAt.IsZero() {
		t.Fatal("ModifiedAt not parsed")
	}
}

func TestAvailableModels_FromInitializeMeta(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	models := a.AvailableModels(context.Background())
	if len(models) != 2 {
		t.Fatalf("got %d models, want 2", len(models))
	}
	if models[0].Name != "prov-a/model-1" || models[0].Alias != "model-1" || models[0].Desc != "Model One" {
		t.Fatalf("unexpected model: %+v", models[0])
	}
	// /model picks by alias, and the agent remembers it for the next session.
	a.SetModel(models[1].Name)
	if got := a.GetModel(); got != "prov-b/model-2" {
		t.Fatalf("GetModel = %q", got)
	}
}

func TestReasoningEfforts_FromInitializeMeta(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	levels := a.AvailableReasoningEfforts()
	if strings.Join(levels, ",") != "off,low,high" {
		t.Fatalf("levels = %v", levels)
	}
	a.SetReasoningEffort("LOW")
	if got := a.GetReasoningEffort(); got != "low" {
		t.Fatalf("GetReasoningEffort = %q", got)
	}
}

func TestSetModel_LiveCallsConfigOption(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	a.SetModel("prov-a/model-x")
	a.SetReasoningEffort("high")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		n := len(srv.configCalls)
		var last string
		if n > 0 {
			last = srv.configCalls[n-1]
		}
		srv.mu.Unlock()
		if n >= 2 && strings.Contains(last, "thought_level") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	srv.mu.Lock()
	calls := append([]string(nil), srv.configCalls...)
	srv.mu.Unlock()
	t.Fatalf("expected model + thought_level set_config_option calls, got %v", calls)
}

func TestGetSessionHistory_OverAcp(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	entries, err := a.GetSessionHistory(context.Background(), "pi-sess-1", 10)
	if err != nil {
		t.Fatalf("GetSessionHistory: %v", err)
	}
	if len(entries) != 2 || entries[0].Role != "user" || entries[1].Content != "hi there" {
		t.Fatalf("unexpected history: %+v", entries)
	}
}

func TestListSkillsAndMemory_OverAcp(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	skills, err := a.ListSkills(context.Background())
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	if len(skills) != 1 || skills[0].Name != "demo-skill" {
		t.Fatalf("unexpected skills: %+v", skills)
	}
	if got := a.GlobalMemoryFile(); got != "/home/u/.pi/agent/AGENTS.md" {
		t.Fatalf("GlobalMemoryFile = %q", got)
	}
	if got := a.ProjectMemoryFile(); got != "/tmp/wd/AGENTS.md" {
		t.Fatalf("ProjectMemoryFile = %q", got)
	}
}

func TestQueue_ActionsOverAcp(t *testing.T) {
	srv := startFakeAcpServer(t)
	srv.mu.Lock()
	srv.queue = map[string]any{
		"steering": []any{},
		"followUp": []any{map[string]any{"id": "q-1", "index": 0, "kind": "followUp", "text": "queued one", "hasImages": false, "queuedAt": 1}},
		"counts":   map[string]any{"steeringCount": 0, "followUpCount": 1},
	}
	srv.mu.Unlock()
	a := newTestAgent(t, srv, "/tmp/wd")
	sess, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	items, err := a.ListQueue(context.Background())
	if err != nil {
		t.Fatalf("ListQueue: %v", err)
	}
	if len(items) != 1 || items[0].ID != "q-1" || items[0].Index != 1 || items[0].Kind != "followUp" {
		t.Fatalf("unexpected queue: %+v", items)
	}
	if _, err := a.RemoveQueueItem(context.Background(), items[0]); err != nil {
		t.Fatalf("RemoveQueueItem: %v", err)
	}
	if _, err := a.ConvertQueueItem(context.Background(), items[0], "steer"); err != nil {
		t.Fatalf("ConvertQueueItem: %v", err)
	}
	if _, err := a.SteerQueueItem(context.Background(), items[0]); err != nil {
		t.Fatalf("SteerQueueItem: %v", err)
	}
	if n, _, err := a.ClearQueue(context.Background()); err != nil || n != 0 {
		t.Fatalf("ClearQueue = %d, %v", n, err)
	}
	srv.mu.Lock()
	calls := append([]string(nil), srv.queueCalls...)
	srv.mu.Unlock()
	for _, want := range []string{`"action":"list"`, `"action":"remove"`, `"action":"convert"`, `"action":"steer"`, `"action":"clear"`} {
		found := false
		for _, c := range calls {
			if strings.Contains(strings.ReplaceAll(c, " ", ""), want) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %s in %v", want, calls)
		}
	}
}

func TestQueue_RequiresSession(t *testing.T) {
	srv := startFakeAcpServer(t)
	a := newTestAgent(t, srv, "/tmp/wd")
	if _, err := a.ListQueue(context.Background()); err == nil {
		t.Fatal("ListQueue without a live session should fail")
	}
}
