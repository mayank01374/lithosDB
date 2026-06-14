package main

import (
	"testing"
	"time"
)

func TestMetricsPercentilesUseMicrosecondBuckets(t *testing.T) {
	var m metrics
	for _, elapsed := range []time.Duration{
		0,
		500 * time.Nanosecond,
		3 * time.Microsecond,
		70 * time.Microsecond,
	} {
		m.record(true, elapsed, nil)
	}

	if got := m.percentile(0.50); got != time.Microsecond {
		t.Fatalf("p50 = %s, want %s", got, time.Microsecond)
	}
	if got := m.percentile(0.75); got != 4*time.Microsecond {
		t.Fatalf("p75 = %s, want %s", got, 4*time.Microsecond)
	}
	if got := m.percentile(0.99); got != 128*time.Microsecond {
		t.Fatalf("p99 = %s, want %s", got, 128*time.Microsecond)
	}
	if got := m.zeroTime.Load(); got != 1 {
		t.Fatalf("zero-duration samples = %d, want 1", got)
	}
	if got := m.percentileText(0.25); got != "n/a (timer resolution)" {
		t.Fatalf("p25 text = %q", got)
	}
}
