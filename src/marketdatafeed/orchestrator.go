package marketdatafeed

import (
	"context"
	"log"
	"time"
)

// OrchestratorConfig configures the main reconnect loop.
type OrchestratorConfig struct {
	GlimpseEndpoints []string
	GlimpseUser      string
	GlimpsePass      string
	MDFEndpoints     []string
	MDFUser          string
	MDFPass          string
	ReconnectDelay   time.Duration
}

// Run is the top-level reconnect loop. It:
//  1. Runs Glimpse to get the starting sequence number
//  2. Runs MDF at that sequence, forwarding ITCH payloads to msgChan
//  3. On MDF disconnect, retries MDF with last sequence
//  4. On MDF connect failure, re-runs Glimpse
//  5. Loops until ctx is cancelled
//
// glimpse and mdf are injectable functions for testing.
func Run(
	ctx context.Context,
	cfg OrchestratorConfig,
	msgChan chan []byte,
	js JetStreamClient,
	stream string,
	glimpseFn func(endpoints []string, user, pass string) (int64, error),
	mdfFn func(endpoints []string, seq int64, user, pass string, msgChan chan<- []byte, ctx context.Context) (int64, error),
) error {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 5 * time.Second
	}
	if glimpseFn == nil {
		glimpseFn = Glimpse
	}
	if mdfFn == nil {
		mdfFn = MDF
	}

	// Start the dispatcher goroutine.
	dispatchCtx, dispatchCancel := context.WithCancel(ctx)
	defer dispatchCancel()
	dispatchDone := make(chan struct{})
	go func() {
		PublishITCH(dispatchCtx, msgChan, js, stream)
		close(dispatchDone)
	}()

	for {
		if ctx.Err() != nil {
			dispatchCancel()
			<-dispatchDone
			return ctx.Err()
		}

		log.Println("orchestrator: starting Glimpse...")
		seq, err := glimpseFn(cfg.GlimpseEndpoints, cfg.GlimpseUser, cfg.GlimpsePass)
		if err != nil {
			log.Printf("orchestrator: Glimpse failed: %v; retrying in %v", err, cfg.ReconnectDelay)
			select {
			case <-ctx.Done():
				dispatchCancel()
				<-dispatchDone
				return ctx.Err()
			case <-time.After(cfg.ReconnectDelay):
			}
			continue
		}

		if seq <= 1 {
			log.Printf("orchestrator: Glimpse returned seq=%d (empty snapshot), retrying immediately", seq)
			continue
		}

		log.Printf("orchestrator: Glimpse returned seq=%d, starting MDF...", seq)
		mdfReconnect(ctx, cfg, seq, msgChan, mdfFn, cfg.ReconnectDelay)
	}
}

// mdfReconnect attempts MDF connections, retrying with the last known
// sequence on disconnect, and re-glimpsing on total failure.
func mdfReconnect(
	ctx context.Context,
	cfg OrchestratorConfig,
	seq int64,
	msgChan chan []byte,
	mdfFn func(endpoints []string, seq int64, user, pass string, msgChan chan<- []byte, ctx context.Context) (int64, error),
	reconnectDelay time.Duration,
) {
	for {
		if ctx.Err() != nil {
			return
		}

		// Try each MDF endpoint.
		var lastSeq int64
		var connected bool
		for _, ep := range cfg.MDFEndpoints {
			log.Printf("orchestrator: trying MDF endpoint %s at seq=%d", ep, seq)
			lastSeq, _ = mdfFn([]string{ep}, seq, cfg.MDFUser, cfg.MDFPass, msgChan, ctx)
			if lastSeq > 0 {
				// Connected and got data before disconnect.
				seq = lastSeq
				connected = true
				log.Printf("orchestrator: MDF disconnected at seq=%d, reconnecting...", seq)
				break
			}
			log.Printf("orchestrator: MDF endpoint %s failed to connect", ep)
		}

		if !connected {
			// All MDF endpoints failed. Re-glimpse.
			log.Printf("orchestrator: all MDF endpoints failed, will re-glimpse")
			select {
			case <-ctx.Done():
				return
			case <-time.After(reconnectDelay):
			}
			return // Return to outer loop for re-glimpse
		}

		// Connected and disconnected — retry MDF with last seq.
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}
