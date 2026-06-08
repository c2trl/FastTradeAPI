package marketdatafeed

import (
	"context"
	"fmt"
	"log"
)

// itchSubjectMap lists known SET ITCH type bytes (from spec.md).
// Used by tests. Production code uses switch in PublishITCH.
var itchSubjectMap = map[byte]string{
	'T': ".T", // Seconds (time)
	'R': ".R", // Order Book Directory
	'e': ".e", // Exchange Directory
	'm': ".m", // Market Directory
	'M': ".M", // Combo Leg Directory
	'L': ".L", // Tick Size Table
	'k': ".k", // Price Limit
	'S': ".S", // System Event
	'O': ".O", // Order Book State
	'l': ".l", // Halt Info
	'b': ".b", // Market By Price
	'Z': ".Z", // Equilibrium Price
	'i': ".i", // Trade Ticker
	'I': ".I", // Trade Statistics
	'f': ".f", // iNAV
	'J': ".J", // Index Price
	'g': ".g", // Market Statistic
	'Q': ".Q", // Reference Price
	'h': ".h", // Open Interest
	'G': ".G", // End of Snapshot
}

// JetStreamClient is a minimal interface for publishing messages.
type JetStreamClient interface {
	Publish(subject string, data []byte) error
}

// Subjects groups pre-computed NATS subjects for all known ITCH types.
// Zero-alloc per message — subjects are built once at startup.
type Subjects struct {
	SecondsTime      string
	OrderBookDir     string
	ExchangeDir      string
	MarketDir        string
	ComboLegDir      string
	TickSizeTable    string
	PriceLimit       string
	SystemEvent      string
	OrderBookState   string
	HaltInfo         string
	MarketByPrice    string
	EquilibriumPrice string
	TradeTicker      string
	TradeStatistics  string
	INAV             string
	IndexPrice       string
	MarketStatistic   string
	ReferencePrice   string
	OpenInterest     string
	EndOfSnapshot    string
}

// NewSubjects builds all subjects for the given stream prefix.
func NewSubjects(stream string) Subjects {
	return Subjects{
		SecondsTime:      stream + ".T",
		OrderBookDir:     stream + ".R",
		ExchangeDir:      stream + ".e",
		MarketDir:        stream + ".m",
		ComboLegDir:      stream + ".M",
		TickSizeTable:    stream + ".L",
		PriceLimit:       stream + ".k",
		SystemEvent:      stream + ".S",
		OrderBookState:   stream + ".O",
		HaltInfo:         stream + ".l",
		MarketByPrice:    stream + ".b",
		EquilibriumPrice: stream + ".Z",
		TradeTicker:      stream + ".i",
		TradeStatistics:  stream + ".I",
		INAV:             stream + ".f",
		IndexPrice:       stream + ".J",
		MarketStatistic:   stream + ".g",
		ReferencePrice:   stream + ".Q",
		OpenInterest:     stream + ".h",
		EndOfSnapshot:    stream + ".G",
	}
}

// Lookup returns the subject for a given ITCH type byte.
func (s Subjects) Lookup(b byte) (string, bool) {
	switch b {
	case 'T':
		return s.SecondsTime, true
	case 'R':
		return s.OrderBookDir, true
	case 'e':
		return s.ExchangeDir, true
	case 'm':
		return s.MarketDir, true
	case 'M':
		return s.ComboLegDir, true
	case 'L':
		return s.TickSizeTable, true
	case 'k':
		return s.PriceLimit, true
	case 'S':
		return s.SystemEvent, true
	case 'O':
		return s.OrderBookState, true
	case 'l':
		return s.HaltInfo, true
	case 'b':
		return s.MarketByPrice, true
	case 'Z':
		return s.EquilibriumPrice, true
	case 'i':
		return s.TradeTicker, true
	case 'I':
		return s.TradeStatistics, true
	case 'f':
		return s.INAV, true
	case 'J':
		return s.IndexPrice, true
	case 'g':
		return s.MarketStatistic, true
	case 'Q':
		return s.ReferencePrice, true
	case 'h':
		return s.OpenInterest, true
	case 'G':
		return s.EndOfSnapshot, true
	default:
		return "", false
	}
}

// PublishITCH reads ITCH payloads from msgChan, extracts the type byte,
// looks up the subject, and publishes to JetStream.
func PublishITCH(ctx context.Context, msgChan chan []byte, js JetStreamClient, stream string) error {
	subjects := NewSubjects(stream)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case payload, ok := <-msgChan:
			if !ok {
				return nil
			}
			if len(payload) == 0 {
				continue
			}
			subject, ok := subjects.Lookup(payload[0])
			if !ok {
				log.Printf("unknown ITCH type: %c (0x%02x)", payload[0], payload[0])
				continue
			}
			if err := js.Publish(subject, payload); err != nil {
				return fmt.Errorf("publish: %w", err)
			}
		}
	}
}
