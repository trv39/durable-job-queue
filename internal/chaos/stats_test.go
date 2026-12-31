// Unit tests for percentile and max float helpers used in latency and crash recovery reporting.
package chaos

import (
	"math"
	"testing"
)

func TestPercentileAndMax(t *testing.T) {
	vals := []float64{50, 10, 40, 20, 30}
	if got := Percentile(vals, 50); math.Abs(got-30) > 1e-9 {
		t.Fatalf("expected P50=30, got %v", got)
	}
	if got := Percentile(vals, 95); math.Abs(got-48) > 1e-9 {
		t.Fatalf("expected P95=48, got %v", got)
	}
	if got := Percentile(vals, 0); math.Abs(got-10) > 1e-9 {
		t.Fatalf("expected P0=10, got %v", got)
	}
	if got := Percentile(vals, 100); math.Abs(got-50) > 1e-9 {
		t.Fatalf("expected P100=50, got %v", got)
	}
	if got := MaxFloat(vals); math.Abs(got-50) > 1e-9 {
		t.Fatalf("expected Max=50, got %v", got)
	}
	if got := Percentile(nil, 50); got != 0 {
		t.Fatalf("expected 0 for empty slice, got %v", got)
	}
}
