package messaging

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/fastclaw-ai/weclaw/ilink"
)

// WeChat's "typing…" fades a few seconds after each sendtyping call, so a single
// call at the start of a long agent turn shows nothing for most of the wait.
// OpenClaw's WeChat channel refreshes it every 3 s (plugin-sdk createTypingCallbacks);
// this mirrors that, with a longer cap because agent turns here often exceed 60 s.
var (
	typingKeepaliveInterval = 3 * time.Second
	typingKeepaliveMax      = 5 * time.Minute
)

// StartTypingKeepalive shows "typing…" now and keeps refreshing it until the
// returned stop function is called (or typingKeepaliveMax passes). stop is
// idempotent, waits for the refresher to exit, then sends a typing cancel.
func StartTypingKeepalive(ctx context.Context, client *ilink.Client, userID, contextToken string) func() {
	kctx, cancel := context.WithTimeout(ctx, typingKeepaliveMax)
	done := make(chan struct{})
	started := time.Now()
	refreshes := 0
	go func() {
		defer close(done)
		if err := SendTypingState(kctx, client, userID, contextToken); err != nil {
			log.Printf("[handler] failed to send typing state: %v", err)
		}
		t := time.NewTicker(typingKeepaliveInterval)
		defer t.Stop()
		for {
			select {
			case <-kctx.Done():
				return
			case <-t.C:
				refreshTyping(kctx, client, userID, contextToken)
				refreshes++
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
			log.Printf("[sender] typing keepalive stopped after %s (%d refreshes)", time.Since(started).Round(time.Second), refreshes)
			if ticket := getCachedTypingTicket(userID); ticket != "" {
				_ = client.SendTyping(context.Background(), userID, ticket, ilink.TypingStatusCancel)
			}
		})
	}
}

// refreshTyping re-sends the typing state quietly with the cached ticket, falling
// back to the logging path (which re-fetches the ticket) when there is none.
func refreshTyping(ctx context.Context, client *ilink.Client, userID, contextToken string) {
	if ticket := getCachedTypingTicket(userID); ticket != "" {
		if err := client.SendTyping(ctx, userID, ticket, ilink.TypingStatusTyping); err == nil {
			return
		}
		invalidateCachedTypingTicket(userID)
	}
	if err := SendTypingState(ctx, client, userID, contextToken); err != nil && ctx.Err() == nil {
		log.Printf("[handler] failed to refresh typing state: %v", err)
	}
}
