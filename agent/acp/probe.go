package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// PiMeta is the vendor `_meta.pi` block a pi-web ACP server returns from
// initialize. It carries the model catalogue and thinking levels so an IM
// client can render /model and /reasoning without creating a session (no side
// effects) and without knowing anything about pi's on-disk configuration.
//
// Servers that do not publish it simply leave Meta() nil; callers fall back to
// the session-scoped `configOptions`.
type PiMeta struct {
	Version        int            `json:"version"`
	Models         []PiModel      `json:"models"`
	ThinkingLevels []string       `json:"thinkingLevels"`
	Defaults       PiMetaDefaults `json:"defaults"`
}

// PiModel is one selectable model: `Value` is "provider/modelId".
type PiModel struct {
	Value          string   `json:"value"`
	Name           string   `json:"name"`
	Description    string   `json:"description"`
	ThinkingLevels []string `json:"thinkingLevels"`
}

// PiMetaDefaults carries the backend's default model / thinking level.
type PiMetaDefaults struct {
	Model         string `json:"model"`
	ThinkingLevel string `json:"thinkingLevel"`
}

// Probe is a short-lived ACP client: initialize once, issue a handful of calls,
// close. It is the shared machinery behind agent.ListSessions (one-shot
// `session/list` probe against a spawned agent) and agent/piweb (native pi-web
// over its ACP socket: session/list, _pi/history, _pi/queue).
//
// It deliberately owns no session: it never calls session/new, so probing never
// allocates a backend conversation.
type Probe struct {
	tr       *transport
	teardown func()
	cancel   context.CancelFunc

	once  sync.Once
	init  acpInitializeResult
	meta  *PiMeta
	calls int
}

// NewProbe wires a probe onto an already-established transport connection. The
// connection is closed by Close (or when ctx is canceled).
func NewProbe(ctx context.Context, conn io.ReadWriteCloser, timeout time.Duration) (*Probe, error) {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	var tr *transport
	tr = newTransport(conn, conn,
		func(string, json.RawMessage) {},
		func(_ string, id json.RawMessage, _ json.RawMessage) {
			_ = tr.respondError(id, -32601, "probe: method not implemented")
		},
	)
	readCtx, cancelRead := context.WithCancel(probeCtx)
	var once sync.Once
	teardown := func() {
		once.Do(func() {
			cancelRead()
			cancel()
			_ = conn.Close()
		})
	}
	go tr.readLoop(readCtx)
	p := &Probe{tr: tr, teardown: teardown, cancel: cancel}
	if err := p.initialize(probeCtx); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

// newProbeForTransport attaches a probe to a transport the caller already owns
// (the spawned-agent path); teardown is the caller's process reaper.
func newProbeForTransport(ctx context.Context, tr *transport, teardown func(), timeout time.Duration) (*Probe, error) {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	p := &Probe{tr: tr, teardown: teardown, cancel: cancel}
	if err := p.initialize(probeCtx); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

func (p *Probe) initialize(ctx context.Context) error {
	raw, err := p.tr.call(ctx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs":       map[string]any{"readTextFile": false, "writeTextFile": false},
			"terminal": false,
		},
		"clientInfo": map[string]any{"name": "cc-connect", "version": "1.0.0"},
	})
	if err != nil {
		return fmt.Errorf("acp: probe initialize: %w", err)
	}
	if err := json.Unmarshal(raw, &p.init); err != nil {
		return fmt.Errorf("acp: probe parse initialize: %w", err)
	}
	if p.init.Meta.Pi != nil {
		p.meta = p.init.Meta.Pi
	}
	return nil
}

// Call issues one JSON-RPC request on the probe connection.
func (p *Probe) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	p.calls++
	return p.tr.call(ctx, method, params)
}

// Meta returns the vendor model catalogue, or nil when the server has none.
func (p *Probe) Meta() *PiMeta {
	return p.meta
}

// ListSessionsSupported reports whether the server advertised session/list.
func (p *Probe) ListSessionsSupported() bool {
	return len(p.init.AgentCapabilities.SessionCapabilities.List) > 0
}

// ListSessions runs `session/list` (optionally scoped to cwd). A server that
// refuses the method is reported as "unsupported" (nil, nil) rather than an
// error, matching the ACP capability contract.
func (p *Probe) ListSessions(ctx context.Context, cwd string) ([]core.AgentSessionInfo, error) {
	entries, err := probeListSessions(ctx, p.tr, cwd)
	if err != nil {
		return nil, err
	}
	if entries == nil {
		return nil, nil
	}
	out := convertSessionList(entries, cwd)
	slog.Debug("acp: probe session/list", "entries", len(out), "cwd", cwd, "calls", p.calls)
	return out, nil
}

// Close releases the probe (and the underlying connection when the probe owns
// it). Safe to call more than once.
func (p *Probe) Close() {
	if p.teardown != nil {
		p.teardown()
	}
}
