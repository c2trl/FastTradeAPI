package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/fasttradeapi/marketdatafeed/src/marketdatafeed"
)

func main() {
	cfg, err := marketdatafeed.LoadConfig()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	// Connect to NATS.
	nc, err := marketdatafeed.ConnectNATS(cfg.NATSURL)
	if err != nil {
		log.Fatalf("nats: %v", err)
	}
	defer nc.Close()

	jsCtx, err := marketdatafeed.CreateJetStream(nc)
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}
	jsPub := &marketdatafeed.JetStreamPublisher{JS: jsCtx}

	// Message channel for ITCH payloads from MDF to dispatcher.
	msgChan := make(chan []byte, 1000)

	// Signal handling for graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("starting marketdatafeed orchestrator (stream=%s)", cfg.NATSStream)
	if err := marketdatafeed.Run(ctx, marketdatafeed.OrchestratorConfig{
		GlimpseEndpoints: cfg.GlimpseEndpoints,
		GlimpseUser:      cfg.GlimpseUser,
		GlimpsePass:      cfg.GlimpsePass,
		MDFEndpoints:     cfg.MDFEndpoints,
		MDFUser:          cfg.MDFUser,
		MDFPass:          cfg.MDFPass,
		ReconnectDelay:   cfg.ReconnectDelay,
	}, msgChan, jsPub, cfg.NATSStream, nil, nil); err != nil {
		log.Printf("orchestrator exited: %v", err)
	}

	log.Println("shutdown complete")
}
