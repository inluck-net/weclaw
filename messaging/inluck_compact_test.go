package messaging

import (
	"context"
	"testing"
	"time"

	"github.com/fastclaw-ai/weclaw/ilink"
)

type fakeCompactAgent struct {
	fakeAgent
	tokens    int
	compacted []string
}

func (f *fakeCompactAgent) ContextTokens(string) (int, bool) { return f.tokens, f.tokens > 0 }
func (f *fakeCompactAgent) Compact(_ context.Context, conv string) (int, int, error) {
	f.compacted = append(f.compacted, conv)
	pre := f.tokens
	f.tokens = 25000
	return pre, 25000, nil
}

func TestIdleCompactPass(t *testing.T) {
	now := time.Now()
	h := newTestHandler()
	h.ux = UXOptions{IdleCompactAfter: time.Hour, IdleCompactMinTokens: 100000, IdleReset: 7 * 24 * time.Hour}
	ag := &fakeCompactAgent{fakeAgent: fakeAgent{infoName: "claude"}, tokens: 210000}
	h.agents["claude"] = ag
	key := activityKey("claude", "u1")

	// Quiet for 30 min: too soon.
	h.touchActivity(key, now.Add(-30*time.Minute))
	h.idleCompactPass(context.Background(), now)
	if len(ag.compacted) != 0 {
		t.Fatal("compacted before the idle threshold")
	}

	// Quiet for 2 h but a run is in flight: skipped, retried later.
	h.touchActivity(key, now.Add(-2*time.Hour))
	v, _ := h.chatGates.LoadOrStore("u1", make(chan struct{}, 1))
	gate := v.(chan struct{})
	gate <- struct{}{}
	h.idleCompactPass(context.Background(), now)
	if len(ag.compacted) != 0 {
		t.Fatal("compacted while a run held the chat")
	}
	<-gate

	// Now free: compacted once, and not again until there is new activity.
	h.idleCompactPass(context.Background(), now)
	h.idleCompactPass(context.Background(), now.Add(time.Hour))
	if len(ag.compacted) != 1 || ag.compacted[0] != "u1" {
		t.Fatalf("compacted = %v, want [u1]", ag.compacted)
	}
	if len(gate) != 0 {
		t.Fatal("gate not released after compaction")
	}

	// New activity, but the session is small now: left alone.
	h.touchActivity(key, now.Add(-90*time.Minute))
	h.idleCompactPass(context.Background(), now)
	if len(ag.compacted) != 1 {
		t.Fatal("compacted a session under the token threshold")
	}

	// Past the idle reset: the next message starts fresh, so don't bother.
	ag.tokens = 210000
	h.touchActivity(key, now.Add(-8*24*time.Hour))
	h.idleCompactPass(context.Background(), now)
	if len(ag.compacted) != 1 {
		t.Fatal("compacted a session that idle reset will drop")
	}
}

func TestIdleCompactOffByDefault(t *testing.T) {
	h := newTestHandler()
	ag := &fakeCompactAgent{fakeAgent: fakeAgent{infoName: "claude"}, tokens: 210000}
	h.agents["claude"] = ag
	h.touchActivity(activityKey("claude", "u1"), time.Now().Add(-5*time.Hour))
	h.idleCompactPass(context.Background(), time.Now())
	if len(ag.compacted) != 0 {
		t.Fatal("compacted with the feature off")
	}
}

type slowAgent struct{ fakeAgent }

func (s *slowAgent) Chat(context.Context, string, string) (string, error) {
	time.Sleep(200 * time.Millisecond)
	return "ok", nil
}

func TestActivityRecordedWhenRunEnds(t *testing.T) {
	h := newTestHandler()
	ag := &slowAgent{fakeAgent{infoName: "claude"}}
	start := time.Now()
	h.chatWithAgent(context.Background(), ag, nil, ilink.WeixinMessage{FromUserID: "u1"}, "hi")
	h.activityMu.Lock()
	got := h.lastActivity[activityKey("claude", "u1")]
	h.activityMu.Unlock()
	if got.Sub(start) < 200*time.Millisecond {
		t.Fatalf("activity recorded %s after start, want the end of the run (>=200ms)", got.Sub(start))
	}
}
