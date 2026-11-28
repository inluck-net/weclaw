package messaging

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastclaw-ai/weclaw/ilink"
)

func TestUploadToCDNRetriesAndReportsErrorCode(t *testing.T) {
	cdnRetryDelay = time.Millisecond
	var calls, alwaysFail int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) == 1 || atomic.LoadInt32(&alwaysFail) == 1 {
			w.Header().Set("X-Error-Code", "-5104001")
			w.WriteHeader(500)
			return
		}
		w.Header().Set("X-Encrypted-Param", "dl-param")
	}))
	defer srv.Close()
	got, err := uploadToCDN(context.Background(), []byte("x"), srv.URL)
	if err != nil || got != "dl-param" || calls != 2 {
		t.Fatalf("got=%q err=%v calls=%d", got, err, calls)
	}

	atomic.StoreInt32(&alwaysFail, 1)
	_, err = uploadToCDN(context.Background(), []byte("x"), srv.URL)
	if err == nil || !strings.Contains(err.Error(), "x-error-code=-5104001") {
		t.Fatalf("err = %v, want the X-Error-Code in it", err)
	}
}

func TestAttachmentFallbackPublishesLink(t *testing.T) {
	dir := t.TempDir()
	cmd := filepath.Join(dir, "share.sh")
	os.WriteFile(cmd, []byte("#!/bin/sh\necho uploading >&2\necho \"https://cdn.example/$(basename \"$1\")\"\n"), 0o755)
	url, err := publishAttachmentFallback(context.Background(), cmd, "/ws/card.png")
	if err != nil || url != "https://cdn.example/card.png" {
		t.Fatalf("url=%q err=%v", url, err)
	}
	bad := filepath.Join(dir, "bad.sh")
	os.WriteFile(bad, []byte("#!/bin/sh\necho nope\n"), 0o755)
	if _, err := publishAttachmentFallback(context.Background(), bad, "/ws/card.png"); err == nil {
		t.Fatal("want error when command prints no URL")
	}
	got := rewriteLinkedAttachments("卡片如下\n/ws/card.png\n完", map[string]string{"/ws/card.png": url})
	if !strings.Contains(got, "card.png：https://cdn.example/card.png") || strings.Contains(got, "\n/ws/card.png\n") {
		t.Fatalf("rewrite = %q", got)
	}
}

func TestAcquireChatQueuesSecondMessage(t *testing.T) {
	h := newTestHandler()
	msg := ilink.WeixinMessage{FromUserID: "u1"}
	rel1, ok := h.acquireChat(context.Background(), nil, msg)
	if !ok {
		t.Fatal("first acquire failed")
	}
	got := make(chan struct{})
	go func() {
		rel2, ok := h.acquireChat(context.Background(), nil, msg)
		if ok {
			close(got)
			rel2()
		}
	}()
	select {
	case <-got:
		t.Fatal("second message ran while the first was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	// Another user is not blocked.
	rel3, ok := h.acquireChat(context.Background(), nil, ilink.WeixinMessage{FromUserID: "u2"})
	if !ok {
		t.Fatal("other user blocked")
	}
	rel3()
	rel1()
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("second message never ran after the first finished")
	}
}

func TestIdleResetStartsFreshSession(t *testing.T) {
	h := newTestHandler()
	h.activityPath = filepath.Join(t.TempDir(), "last_activity.json")
	h.ux = UXOptions{IdleReset: time.Hour}
	ag := &fakeAgent{infoName: "claude"}
	msg := ilink.WeixinMessage{FromUserID: "u1"}

	// First contact: no history, no reset.
	reply, _ := h.chatWithAgent(context.Background(), ag, nil, msg, "hi")
	if len(ag.resetConversationIDs) != 0 || strings.Contains(reply, "自动开新会话") {
		t.Fatalf("unexpected reset on first contact: %v %q", ag.resetConversationIDs, reply)
	}
	// Recent activity: no reset.
	h.chatWithAgent(context.Background(), ag, nil, msg, "hi")
	if len(ag.resetConversationIDs) != 0 {
		t.Fatal("reset despite recent activity")
	}
	// Quiet for 3 days: reset, and say so.
	h.touchActivity(activityKey("claude", "u1"), time.Now().Add(-72*time.Hour))
	reply, _ = h.chatWithAgent(context.Background(), ag, nil, msg, "hi")
	if len(ag.resetConversationIDs) != 1 || !strings.Contains(reply, "3 天") {
		t.Fatalf("resets=%v reply=%q", ag.resetConversationIDs, reply)
	}
	// Persisted for restarts.
	h2 := newTestHandler()
	h2.activityPath = h.activityPath
	h2.loadLastActivity()
	if exp, _ := h2.idleExpired(activityKey("claude", "u1"), time.Now(), time.Hour); exp {
		t.Fatal("activity not persisted")
	}
}

func TestErrorReplySuppressedAfterInterim(t *testing.T) {
	if errorReply(errRepliedAlready) != "" {
		t.Fatal("want empty")
	}
	if errorReply(os.ErrNotExist) == "" {
		t.Fatal("want text")
	}
}
