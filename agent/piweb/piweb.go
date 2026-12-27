// Package piweb connects cc-connect directly to a pi-web session as an ACP
// agent over a Unix socket or TCP. pi-web
// (https://www.npmjs.com/package/@aiti-ai/pi-web, `npm install -g @aiti-ai/pi-web`)
// is the Web UI for the pi coding agent; this agent type is dedicated to it.
// Unlike type=acp, no connector subprocess is spawned: the pi-web side
// (aiti-channels extension) runs the ACP server in-process and listens on
// <pi-web dataDir>/acp/<instance>.sock; this package dials that socket and
// delegates the whole ACP session machinery (handshake, session/update
// translation, permission handling) to agent/acp.NewSession.
//
// Everything is answered over that socket — this package has NO filesystem
// knowledge of pi (no session directory encoding, no .jsonl parsing, no
// models.json reading). Session lists, transcripts, the model catalogue and
// the streaming queue all come from the pi-web side:
//
//	initialize._meta.pi     → model catalogue + thinking levels (for /model, /reasoning)
//	session/list            → past sessions (for /list, /switch, /search)
//	configOptions           → per-session model / thought_level (session/set_config_option)
//	_pi/history             → transcript rows (for /history)
//	_pi/skills, _pi/memory  → skills + instruction files
//	_pi/queue               → steer / followUp queue management (for /queue)
//
// socket also accepts "tcp://host:port" — the transport usable on Windows,
// where the pi-web ACP server serves a named pipe that Go's net.Dial("unix")
// cannot reach (and libuv cannot listen on AF_UNIX in the first place).
//
// On Unix, connections fail closed unless the socket is owned by the current
// user, has no group/other permission bits (0600), and its direct parent
// directory is not group/other writable (0700 recommended). This keeps
// another local user from replacing the socket and impersonating pi-web.
package piweb

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/agent/acp"
	"github.com/chenhg5/cc-connect/core"
)

// dialTimeout bounds how long StartSession waits for the socket (Unix or
// TCP) to accept. The ACP server lives inside the pi-web process; when
// pi-web is down the connect fails fast, but a hung accept would otherwise
// block the engine's session start indefinitely.
const dialTimeout = 5 * time.Second

// probeTimeout bounds one-shot probes (session/list, _meta, _pi/*). They are
// local socket round-trips; anything slower is a broken backend, and the IM
// command should say so instead of hanging.
const probeTimeout = 8 * time.Second

// metaTTL caches the initialize `_meta.pi` block between IM commands. This is a
// cache, not polling: it is only filled when a command asks for it.
const metaTTL = 60 * time.Second

func init() {
	core.RegisterAgent("piweb", New)
}

type Agent struct {
	mu          sync.RWMutex
	workDir     string
	socket      string
	displayName string

	// model / thinking are the IM-side picks; they outlive a session and are
	// re-applied on the next session/new|load (`_meta`) and live-applied to an
	// active session through session/set_config_option.
	model    string
	thinking string

	active core.AgentSession

	metaMu   sync.Mutex
	meta     *acp.PiMeta
	metaAt   time.Time
	listDown bool
}

// New builds a piweb agent from project options.
// Required: options["socket"] — pi-web ACP socket; either a Unix socket path
// (e.g. ~/.pi/web/data/aiti-channels/cache/acp/default.sock) or
// "tcp://127.0.0.1:<port>" (Windows, where the ACP server serves a named
// pipe; the TCP listener is configured on the pi-web side).
// Required: options["work_dir"] — the agent's working directory. Unlike other
// agent types this has no implicit "." default: the working directory is the
// agent's file scope, so it must be stated explicitly.
// Optional: options["display_name"], options["model"], options["thinking"].
func New(opts map[string]any) (core.Agent, error) {
	workDir, _ := opts["work_dir"].(string)
	workDir = strings.TrimSpace(workDir)
	if workDir == "" {
		return nil, fmt.Errorf("piweb: agent option \"work_dir\" is required")
	}
	socket, _ := opts["socket"].(string)
	socket = strings.TrimSpace(socket)
	if socket == "" {
		return nil, fmt.Errorf("piweb: agent option \"socket\" is required (pi-web ACP socket: a Unix socket path e.g. ~/.pi/web/data/aiti-channels/cache/acp/default.sock, or tcp://127.0.0.1:<port> on Windows)")
	}
	rawSocket := socket
	socket, err := expandSocketPath(rawSocket)
	if err != nil {
		return nil, fmt.Errorf("piweb: expand socket path %q: %w", rawSocket, err)
	}
	displayName, _ := opts["display_name"].(string)
	displayName = strings.TrimSpace(displayName)
	if displayName == "" {
		displayName = "pi-web"
	}
	model, _ := opts["model"].(string)
	thinking, _ := opts["thinking"].(string)
	return &Agent{
		workDir:     workDir,
		socket:      socket,
		displayName: displayName,
		model:       strings.TrimSpace(model),
		thinking:    strings.TrimSpace(thinking),
	}, nil
}

// expandSocketPath expands a leading ~ or ~/ in a Unix socket path. The config
// loader expands it too; doing it here as well covers callers that construct
// the agent directly and options copied across workspaces.
func expandSocketPath(socket string) (string, error) {
	if socket != "~" && !strings.HasPrefix(socket, "~/") {
		return socket, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if socket == "~" {
		return home, nil
	}
	return filepath.Join(home, socket[2:]), nil
}

func (a *Agent) Name() string { return "piweb" }

func (a *Agent) SetWorkDir(dir string) {
	a.mu.Lock()
	a.workDir = dir
	a.mu.Unlock()
}

func (a *Agent) GetWorkDir() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.workDir
}

// WorkspaceAgentOptions snapshots the options needed to recreate this agent
// in another workspace; the engine overrides work_dir itself.
func (a *Agent) WorkspaceAgentOptions() map[string]any {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := map[string]any{
		"socket":       a.socket,
		"display_name": a.displayName,
	}
	if a.model != "" {
		out["model"] = a.model
	}
	if a.thinking != "" {
		out["thinking"] = a.thinking
	}
	return out
}

// parseSocket splits the configured socket into a net.Dial network type and
// an address. "tcp://host:port" selects TCP — the transport usable on
// Windows, where the pi-web ACP server serves a named pipe that Go cannot
// dial as a Unix socket. Anything else is a Unix socket path.
func parseSocket(socket string) (network, addr string) {
	if rest, ok := strings.CutPrefix(socket, "tcp://"); ok {
		return "tcp", rest
	}
	return "unix", socket
}

func (a *Agent) dial(ctx context.Context) (net.Conn, error) {
	a.mu.RLock()
	socket := a.socket
	a.mu.RUnlock()
	network, addr := parseSocket(socket)
	if network == "unix" {
		if err := validateUnixSocket(addr); err != nil {
			return nil, err
		}
	}
	conn, err := (&net.Dialer{Timeout: dialTimeout}).DialContext(ctx, network, addr)
	if err != nil {
		if network == "tcp" {
			return nil, fmt.Errorf("piweb: dial pi-web ACP socket %s: %w (pi-web not running, or its ACP server TCP listener not up on this address)", socket, err)
		}
		return nil, fmt.Errorf("piweb: dial pi-web ACP socket %s: %w (pi-web not running, or aiti-channels ACP server not listening on this instance)", socket, err)
	}
	return conn, nil
}

// probe opens one short-lived ACP connection for a request/response exchange.
// Callers must Close it.
func (a *Agent) probe(ctx context.Context) (*acp.Probe, error) {
	conn, err := a.dial(ctx)
	if err != nil {
		return nil, err
	}
	p, err := acp.NewProbe(ctx, conn, probeTimeout)
	if err != nil {
		return nil, fmt.Errorf("piweb: ACP initialize: %w", err)
	}
	return p, nil
}

func (a *Agent) StartSession(ctx context.Context, sessionID string) (core.AgentSession, error) {
	a.mu.RLock()
	workDir := a.workDir
	model := a.model
	thinking := a.thinking
	a.mu.RUnlock()

	conn, err := a.dial(ctx)
	if err != nil {
		return nil, err
	}
	sess, err := acp.NewSession(ctx, conn, acp.SessionConfig{
		WorkDir:              workDir,
		ResumeSessionID:      sessionID,
		InitialModel:         model,
		InitialThinkingLevel: thinking,
		NoResumeFallback:     true,
	})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	a.mu.Lock()
	a.active = sess
	a.mu.Unlock()
	return sess, nil
}

func (a *Agent) Stop() error { return nil }

// -- session listing --------------------------------------------------------

// ListSessions returns the pi-web sessions of this workspace, fetched over ACP
// (`session/list`). The pi-web side owns the catalogue — this package never
// reads pi's session files.
func (a *Agent) ListSessions(ctx context.Context) ([]core.AgentSessionInfo, error) {
	a.mu.RLock()
	down := a.listDown
	workDir := a.workDir
	a.mu.RUnlock()
	if down {
		return nil, nil
	}
	p, err := a.probe(ctx)
	if err != nil {
		return nil, err
	}
	defer p.Close()
	sessions, err := p.ListSessions(ctx, absPath(workDir))
	if err != nil {
		return nil, fmt.Errorf("piweb: session/list: %w", err)
	}
	if sessions == nil {
		// The pi-web side is older than this client (no session/list): cache the
		// miss so every /list does not pay a probe round-trip.
		a.mu.Lock()
		a.listDown = true
		a.mu.Unlock()
		slog.Info("piweb: backend does not support session/list (older aiti-channels); /sessions stays empty")
		return nil, nil
	}
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].ModifiedAt.After(sessions[j].ModifiedAt)
	})
	return sessions, nil
}

// -- history ----------------------------------------------------------------

// GetSessionHistory returns the transcript of a pi session over `_pi/history`.
func (a *Agent) GetSessionHistory(ctx context.Context, sessionID string, limit int) ([]core.HistoryEntry, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, nil
	}
	p, err := a.probe(ctx)
	if err != nil {
		return nil, err
	}
	defer p.Close()
	raw, err := p.Call(ctx, "_pi/history", map[string]any{"sessionId": sessionID, "limit": limit})
	if err != nil {
		return nil, fmt.Errorf("piweb: _pi/history: %w", err)
	}
	var out struct {
		Messages []struct {
			Role      string `json:"role"`
			Text      string `json:"text"`
			Timestamp string `json:"timestamp"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("piweb: parse _pi/history: %w", err)
	}
	entries := make([]core.HistoryEntry, 0, len(out.Messages))
	for _, m := range out.Messages {
		entries = append(entries, core.HistoryEntry{Role: m.Role, Content: m.Text})
	}
	return entries, nil
}

// -- model / reasoning ------------------------------------------------------

// metaBlock returns the cached initialize `_meta.pi` catalogue, refreshing it
// when stale. Servers without `_meta` yield (nil, nil) and callers degrade to
// "not supported".
func (a *Agent) metaBlock(ctx context.Context) (*acp.PiMeta, error) {
	a.metaMu.Lock()
	defer a.metaMu.Unlock()
	if a.meta != nil && time.Since(a.metaAt) < metaTTL {
		return a.meta, nil
	}
	p, err := a.probe(ctx)
	if err != nil {
		if a.meta != nil {
			return a.meta, nil // stale is better than nothing when pi-web is down
		}
		return nil, err
	}
	defer p.Close()
	meta := p.Meta()
	if meta == nil {
		return nil, nil
	}
	a.meta = meta
	a.metaAt = time.Now()
	return meta, nil
}

// SetModel records the IM-side pick (re-applied on the next session) and
// live-applies it to the active session via session/set_config_option.
func (a *Agent) SetModel(model string) {
	model = strings.TrimSpace(model)
	a.mu.Lock()
	a.model = model
	active := a.active
	a.mu.Unlock()
	if live, ok := active.(interface{ SetLiveModel(string) bool }); ok && model != "" {
		if !live.SetLiveModel(model) {
			slog.Warn("piweb: live model switch not applied (will take effect on the next session)", "model", model)
		}
	}
	slog.Info("piweb: model changed", "model", model)
}

func (a *Agent) GetModel() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.model
}

// AvailableModels lists the catalogue published by the pi-web side. Called with
// a context by /model. Falls back to nil (the engine then reports "no models")
// when the backend predates `_meta.pi`.
func (a *Agent) AvailableModels(ctx context.Context) []core.ModelOption {
	meta, err := a.metaBlock(ctx)
	if err != nil {
		slog.Warn("piweb: AvailableModels probe failed", "error", err)
		return nil
	}
	if meta == nil || len(meta.Models) == 0 {
		return nil
	}
	out := make([]core.ModelOption, 0, len(meta.Models))
	aliasCount := map[string]int{}
	for _, m := range meta.Models {
		alias := shortModelAlias(m.Value)
		aliasCount[alias]++
		out = append(out, core.ModelOption{
			Name:  m.Value,
			Alias: alias,
			Desc:  m.Name,
		})
	}
	// An ambiguous alias (/model <id> matches two providers) must not be offered:
	// the engine resolves aliases by unique match.
	for i := range out {
		if aliasCount[out[i].Alias] > 1 {
			out[i].Alias = ""
		}
	}
	return out
}

func (a *Agent) SetReasoningEffort(effort string) {
	effort = strings.ToLower(strings.TrimSpace(effort))
	a.mu.Lock()
	a.thinking = effort
	active := a.active
	a.mu.Unlock()
	if live, ok := active.(interface{ SetLiveThoughtLevel(string) bool }); ok && effort != "" {
		if !live.SetLiveThoughtLevel(effort) {
			slog.Warn("piweb: live thinking-level switch not applied (will take effect on the next session)", "level", effort)
		}
	}
	slog.Info("piweb: thinking level changed", "level", effort)
}

func (a *Agent) GetReasoningEffort() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.thinking
}

// AvailableReasoningEfforts returns the levels advertised by the backend. The
// interface has no context, so this does one short blocking probe (only on the
// /reasoning command path) and falls back to the cache.
func (a *Agent) AvailableReasoningEfforts() []string {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	meta, err := a.metaBlock(ctx)
	if err != nil || meta == nil || len(meta.ThinkingLevels) == 0 {
		return nil
	}
	return append([]string(nil), meta.ThinkingLevels...)
}

// -- skills / memory --------------------------------------------------------

// ListSkills reports the enabled skills of the live session (pi's own catalogue;
// disabled skills never leak because the backend filters them).
func (a *Agent) ListSkills(ctx context.Context) ([]*core.Skill, error) {
	sid := a.currentSessionID()
	if sid == "" {
		return nil, nil
	}
	p, err := a.probe(ctx)
	if err != nil {
		return nil, err
	}
	defer p.Close()
	raw, err := p.Call(ctx, "_pi/skills", map[string]any{"sessionId": sid})
	if err != nil {
		return nil, fmt.Errorf("piweb: _pi/skills: %w", err)
	}
	var out struct {
		Skills []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"skills"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("piweb: parse _pi/skills: %w", err)
	}
	skills := make([]*core.Skill, 0, len(out.Skills))
	for _, s := range out.Skills {
		skills = append(skills, &core.Skill{Name: s.Name, DisplayName: s.Name, Description: s.Description})
	}
	return skills, nil
}

// ProjectMemoryFile / GlobalMemoryFile answer pi's instruction-file paths. The
// pi-web side owns the convention; this asks it once and caches the answer.
func (a *Agent) ProjectMemoryFile() string { return a.memory()[1] }

func (a *Agent) GlobalMemoryFile() string { return a.memory()[0] }

func (a *Agent) memory() [2]string {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	a.mu.RLock()
	workDir := a.workDir
	a.mu.RUnlock()
	p, err := a.probe(ctx)
	if err != nil {
		return [2]string{"", ""}
	}
	defer p.Close()
	raw, err := p.Call(ctx, "_pi/memory", map[string]any{"cwd": absPath(workDir)})
	if err != nil {
		return [2]string{"", ""}
	}
	var out struct {
		Global  string `json:"global"`
		Project string `json:"project"`
	}
	if json.Unmarshal(raw, &out) != nil {
		return [2]string{"", ""}
	}
	return [2]string{out.Global, out.Project}
}

// -- queue (QueueManager) ---------------------------------------------------

type queuePayload struct {
	Steering []queueEntry `json:"steering"`
	FollowUp []queueEntry `json:"followUp"`
	Counts   struct {
		SteeringCount int `json:"steeringCount"`
		FollowUpCount int `json:"followUpCount"`
	} `json:"counts"`
	Cleared int `json:"cleared"`
}

type queueEntry struct {
	ID        string `json:"id"`
	Index     int    `json:"index"`
	Kind      string `json:"kind"`
	Text      string `json:"text"`
	HasImages bool   `json:"hasImages"`
	QueuedAt  int64  `json:"queuedAt"`
}

func (p queuePayload) items() []core.QueueItem {
	out := make([]core.QueueItem, 0, len(p.Steering)+len(p.FollowUp))
	flat := 0
	for _, e := range p.Steering {
		flat++
		out = append(out, core.QueueItem{Index: flat, Kind: "steer", Text: e.Text, ID: e.ID, HasImages: e.HasImages, QueuedAt: e.QueuedAt})
	}
	for _, e := range p.FollowUp {
		flat++
		out = append(out, core.QueueItem{Index: flat, Kind: "followUp", Text: e.Text, ID: e.ID, HasImages: e.HasImages, QueuedAt: e.QueuedAt})
	}
	return out
}

func (a *Agent) queueCall(ctx context.Context, params map[string]any) (queuePayload, error) {
	var out queuePayload
	sid := a.currentSessionID()
	if sid == "" {
		return out, fmt.Errorf("piweb: 当前没有活跃会话（先发一条消息或 /new）")
	}
	p, err := a.probe(ctx)
	if err != nil {
		return out, err
	}
	defer p.Close()
	params["sessionId"] = sid
	raw, err := p.Call(ctx, "_pi/queue", params)
	if err != nil {
		return out, fmt.Errorf("piweb: _pi/queue: %w", err)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("piweb: parse _pi/queue: %w", err)
	}
	return out, nil
}

func (a *Agent) ListQueue(ctx context.Context) ([]core.QueueItem, error) {
	p, err := a.queueCall(ctx, map[string]any{"action": "list"})
	if err != nil {
		return nil, err
	}
	return p.items(), nil
}

func (a *Agent) RemoveQueueItem(ctx context.Context, item core.QueueItem) ([]core.QueueItem, error) {
	p, err := a.queueCall(ctx, map[string]any{"action": "remove", "id": item.ID, "kind": item.Kind})
	if err != nil {
		return nil, err
	}
	return p.items(), nil
}

func (a *Agent) ConvertQueueItem(ctx context.Context, item core.QueueItem, targetKind string) ([]core.QueueItem, error) {
	p, err := a.queueCall(ctx, map[string]any{"action": "convert", "id": item.ID, "kind": item.Kind, "targetKind": targetKind})
	if err != nil {
		return nil, err
	}
	return p.items(), nil
}

func (a *Agent) SteerQueueItem(ctx context.Context, item core.QueueItem) ([]core.QueueItem, error) {
	p, err := a.queueCall(ctx, map[string]any{"action": "steer", "id": item.ID, "kind": item.Kind})
	if err != nil {
		return nil, err
	}
	return p.items(), nil
}

func (a *Agent) ClearQueue(ctx context.Context) (int, []core.QueueItem, error) {
	p, err := a.queueCall(ctx, map[string]any{"action": "clear"})
	if err != nil {
		return 0, nil, err
	}
	return p.Cleared, p.items(), nil
}

var (
	_ core.Agent                           = (*Agent)(nil)
	_ core.ModelSwitcher                   = (*Agent)(nil)
	_ core.ReasoningEffortSwitcher         = (*Agent)(nil)
	_ core.WorkDirSwitcher                 = (*Agent)(nil)
	_ core.HistoryProvider                 = (*Agent)(nil)
	_ core.SkillCatalogProvider            = (*Agent)(nil)
	_ core.MemoryFileProvider              = (*Agent)(nil)
	_ core.QueueManager                    = (*Agent)(nil)
	_ core.WorkspaceAgentOptionSnapshotter = (*Agent)(nil)
)

// -- AgentDoctorInfo --------------------------------------------------------

func (a *Agent) CLIBinaryName() string { return "pi-web" }

func (a *Agent) CLIDisplayName() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.displayName == "" {
		return "pi-web"
	}
	return a.displayName
}

// -- helpers ----------------------------------------------------------------

func (a *Agent) currentSessionID() string {
	a.mu.RLock()
	active := a.active
	a.mu.RUnlock()
	if active == nil || !active.Alive() {
		return ""
	}
	return active.CurrentSessionID()
}

func shortModelAlias(ref string) string {
	if i := strings.LastIndex(ref, "/"); i >= 0 && i+1 < len(ref) {
		return ref[i+1:]
	}
	return ref
}

func absPath(dir string) string {
	if dir == "" {
		return ""
	}
	if abs, err := filepath.Abs(dir); err == nil {
		return abs
	}
	return dir
}
