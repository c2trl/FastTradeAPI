package marketdatafeed

import (
	"testing"
)

var lookupResult string

func BenchmarkSubjectsLookup(b *testing.B) {
	s := NewSubjects("itch-marketdata")
	types := []byte{'T', 'R', 'e', 'm', 'M', 'L', 'k', 'S', 'O', 'l', 'b', 'Z', 'i', 'I', 'f', 'J', 'g', 'Q', 'h', 'G'}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		v, ok := s.Lookup(types[i%len(types)])
		if !ok {
			b.Fatal("lookup failed")
		}
		lookupResult = v
	}
}

func BenchmarkSubjectsDirectSwitch(b *testing.B) {
	s := NewSubjects("itch-marketdata")
	types := []byte{'T', 'R', 'e', 'm', 'M', 'L', 'k', 'S', 'O', 'l', 'b', 'Z', 'i', 'I', 'f', 'J', 'g', 'Q', 'h', 'G'}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b := types[i%len(types)]
		var v string
		switch b {
		case 'T':
			v = s.SecondsTime
		case 'R':
			v = s.OrderBookDir
		case 'e':
			v = s.ExchangeDir
		case 'm':
			v = s.MarketDir
		case 'M':
			v = s.ComboLegDir
		case 'L':
			v = s.TickSizeTable
		case 'k':
			v = s.PriceLimit
		case 'S':
			v = s.SystemEvent
		case 'O':
			v = s.OrderBookState
		case 'l':
			v = s.HaltInfo
		case 'b':
			v = s.MarketByPrice
		case 'Z':
			v = s.EquilibriumPrice
		case 'i':
			v = s.TradeTicker
		case 'I':
			v = s.TradeStatistics
		case 'f':
			v = s.INAV
		case 'J':
			v = s.IndexPrice
		case 'g':
			v = s.MarketStatistic
		case 'Q':
			v = s.ReferencePrice
		case 'h':
			v = s.OpenInterest
		case 'G':
			v = s.EndOfSnapshot
		}
		lookupResult = v
	}
}

func BenchmarkInlineCheck(b *testing.B) {
	b.Run("lookup-method", func(b *testing.B) {
		s := NewSubjects("x")
		for i := 0; i < b.N; i++ {
			v, _ := s.Lookup('T')
			lookupResult = v
		}
	})
	b.Run("inline-switch", func(b *testing.B) {
		s := NewSubjects("x")
		for i := 0; i < b.N; i++ {
			v := s.SecondsTime
			lookupResult = v
		}
	})
}

func (s Subjects) LookupIf(b byte) (string, bool) {
	if b == 'T' {
		return s.SecondsTime, true
	}
	if b == 'R' {
		return s.OrderBookDir, true
	}
	if b == 'e' {
		return s.ExchangeDir, true
	}
	if b == 'm' {
		return s.MarketDir, true
	}
	if b == 'M' {
		return s.ComboLegDir, true
	}
	if b == 'L' {
		return s.TickSizeTable, true
	}
	if b == 'k' {
		return s.PriceLimit, true
	}
	if b == 'S' {
		return s.SystemEvent, true
	}
	if b == 'O' {
		return s.OrderBookState, true
	}
	if b == 'l' {
		return s.HaltInfo, true
	}
	if b == 'b' {
		return s.MarketByPrice, true
	}
	if b == 'Z' {
		return s.EquilibriumPrice, true
	}
	if b == 'i' {
		return s.TradeTicker, true
	}
	if b == 'I' {
		return s.TradeStatistics, true
	}
	if b == 'f' {
		return s.INAV, true
	}
	if b == 'J' {
		return s.IndexPrice, true
	}
	if b == 'g' {
		return s.MarketStatistic, true
	}
	if b == 'Q' {
		return s.ReferencePrice, true
	}
	if b == 'h' {
		return s.OpenInterest, true
	}
	if b == 'G' {
		return s.EndOfSnapshot, true
	}
	return "", false
}

func BenchmarkLookupIf(b *testing.B) {
	s := NewSubjects("itch-marketdata")
	types := []byte{'T', 'R', 'e', 'm', 'M', 'L', 'k', 'S', 'O', 'l', 'b', 'Z', 'i', 'I', 'f', 'J', 'g', 'Q', 'h', 'G'}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, ok := s.LookupIf(types[i%len(types)])
		if !ok {
			b.Fatal("lookup failed")
		}
		lookupResult = v
	}
}
