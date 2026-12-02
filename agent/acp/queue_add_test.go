package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// TestSession_AddQueueItem_SerializesAndCallsPiQueueAdd pins the busy-forward
// contract: the message text carries the Send-style attachment serialization
// (file path refs) and lands on `_pi/queue` with action "add".
func TestSession_AddQueueItem_SerializesAndCallsPiQueueAdd(t *testing.T) {
	s, wResp, rReq := newTestSession(t, nil)

	var gotAction, gotText, gotSessionID string
	done := make(chan struct{})
	go func() {
		defer close(done)
		sc := bufio.NewScanner(rReq)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params struct {
					SessionID string `json:"sessionId"`
					Action    string `json:"action"`
					Text      string `json:"text"`
				} `json:"params"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				continue
			}
			if req.Method != "_pi/queue" {
				continue
			}
			gotAction = req.Params.Action
			gotText = req.Params.Text
			gotSessionID = req.Params.SessionID
			_, _ = fmt.Fprintf(wResp, `{"jsonrpc":"2.0","id":%s,"result":{"counts":{"followUpCount":1}}}`+"\n", req.ID)
			return
		}
	}()

	file := core.FileAttachment{FileName: "notes.txt", MimeType: "text/plain", Data: []byte("hello file")}
	if err := s.AddQueueItem(context.Background(), "hello", "msg-1", nil, []core.FileAttachment{file}); err != nil {
		t.Fatalf("AddQueueItem failed: %v", err)
	}
	<-done

	if gotAction != "add" || gotSessionID != "test-session-id" {
		t.Fatalf("wrong call: action=%q sessionId=%q", gotAction, gotSessionID)
	}
	if !strings.Contains(gotText, "hello") {
		t.Fatalf("original text lost: %q", gotText)
	}
	if !strings.Contains(gotText, "notes.txt") || !strings.Contains(gotText, ".cc-connect/attachments/") {
		t.Fatalf("file path ref not appended: %q", gotText)
	}
}

// TestSession_AddQueueItem_ErrorPropagates: any transport/RPC failure must
// surface so the engine falls back to its local pending queue.
func TestSession_AddQueueItem_ErrorPropagates(t *testing.T) {
	s, wResp, rReq := newTestSession(t, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sc := bufio.NewScanner(rReq)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				continue
			}
			if req.Method != "_pi/queue" {
				continue
			}
			// Older ACP server without the add action: method not implemented.
			_, _ = fmt.Fprintf(wResp, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"method not implemented: _pi/queue"}}`+"\n", req.ID)
			return
		}
	}()
	if err := s.AddQueueItem(context.Background(), "hello", "msg-1", nil, nil); err == nil {
		t.Fatal("want error from unimplemented add, got nil")
	}
	<-done
}
