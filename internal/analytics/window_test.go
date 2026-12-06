package analytics

import (
	"math"
	"testing"
)

func TestForecastUsesPreviousWindow(t *testing.T) {
	w := NewWindow(3)
	for _, x := range []float64{1, 2, 3} {
		w.Observe(x)
	}
	r := w.Observe(100)
	if !r.Ready || r.Mean != 2 || !r.Anomaly {
		t.Fatalf("unexpected result: %+v", r)
	}
	r = w.Observe(4)
	if math.Abs(r.Mean-35) > 1e-9 {
		t.Fatalf("window did not slide: %+v", r)
	}
}

func TestConstantWindowAndWarmup(t *testing.T) {
	w := NewWindow(50)
	for i := 0; i < 50; i++ {
		if w.Observe(10).Anomaly {
			t.Fatal("anomaly during warmup")
		}
	}
	if r := w.Observe(10); r.Anomaly || !r.Ready || r.ZScore != nil {
		t.Fatalf("constant value: %+v", r)
	}
	if r := w.Observe(11); !r.Anomaly || r.ZScore != nil {
		t.Fatalf("constant baseline change: %+v", r)
	}
}

func TestThresholdIsStrict(t *testing.T) {
	w := NewWindow(4)
	for _, x := range []float64{-1, -1, 1, 1} {
		w.Observe(x)
	}
	if r := w.Observe(2); r.Anomaly || r.ZScore == nil || *r.ZScore != 2 {
		t.Fatalf("expected strict > 2: %+v", r)
	}
}
