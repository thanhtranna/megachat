package middleware

import (
	"fmt"
	"testing"
)

func BenchmarkRateLimiterAllow_SameKey(b *testing.B) {
	// High limits so we never throttle — measures pure shard-lookup + token-refill cost
	rl := NewRateLimiter(10_000_000, 10_000_000, nil)
	for b.Loop() {
		rl.Allow("192.168.1.1")
	}
}

func BenchmarkRateLimiterAllow_UniqueKeys(b *testing.B) {
	rl := NewRateLimiter(10_000_000, 10_000_000, nil)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		rl.Allow(fmt.Sprintf("10.%d.%d.%d", i%256, (i/256)%256, (i/65536)%256))
		i++
	}
}

func BenchmarkRateLimiterAllow_Throttled(b *testing.B) {
	// Measures the deny path — bucket is always empty
	rl := NewRateLimiter(0, 0, nil)
	for b.Loop() {
		rl.Allow("192.168.1.1")
	}
}

func BenchmarkRateLimiterAllow_Parallel_SameKey(b *testing.B) {
	rl := NewRateLimiter(10_000_000, 10_000_000, nil)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rl.Allow("192.168.1.1")
		}
	})
}

func BenchmarkRateLimiterAllow_Parallel_UniqueKeys(b *testing.B) {
	rl := NewRateLimiter(10_000_000, 10_000_000, nil)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			rl.Allow(fmt.Sprintf("10.%d.%d.1", i%256, (i/256)%256))
			i++
		}
	})
}

func BenchmarkRateLimiterAllow_HotCache(b *testing.B) {
	// Pre-populate 500K keys to simulate a busy gateway under steady load
	rl := NewRateLimiter(10_000_000, 10_000_000, nil)
	for i := range 500_000 {
		rl.Allow(fmt.Sprintf("10.%d.%d.%d", i%256, (i/256)%256, (i/65536)%256))
	}
	i := 0
	for b.Loop() {
		rl.Allow(fmt.Sprintf("10.%d.%d.%d", i%256, (i/256)%256, (i/65536)%256))
		i++
	}
}
