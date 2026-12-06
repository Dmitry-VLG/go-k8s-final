// Package analytics calculates forecasts and detects anomalies in a rolling window.
package analytics

import "math"

// Result describes the prediction made before the current observation was added.
type Result struct {
	Samples int      `json:"samples"`
	Mean    float64  `json:"mean"`
	StdDev  float64  `json:"stddev"`
	ZScore  *float64 `json:"z_score"`
	Anomaly bool     `json:"anomaly"`
	Ready   bool     `json:"ready"`
}

// Window is intentionally not concurrent-safe. Use it from a single goroutine.
type Window struct {
	values []float64
	next   int
	count  int
}

func NewWindow(size int) *Window {
	if size < 2 {
		panic("window size must be at least 2")
	}
	return &Window{values: make([]float64, size)}
}

// Observe tests x against previous observations, then includes it in the window.
// It avoids contaminating the reference distribution with the observation tested.
func (w *Window) Observe(x float64) Result {
	r := Result{Samples: w.count, Ready: w.count == len(w.values)}
	if w.count > 0 {
		for i := 0; i < w.count; i++ {
			r.Mean += w.values[i]
		}
		r.Mean /= float64(w.count)
		var squared float64
		for i := 0; i < w.count; i++ {
			d := w.values[i] - r.Mean
			squared += d * d
		}
		r.StdDev = math.Sqrt(squared / float64(w.count))
		if r.Ready {
			if r.StdDev == 0 {
				// With a constant baseline, any different value is an anomaly.
				r.Anomaly = x != r.Mean
			} else {
				z := (x - r.Mean) / r.StdDev
				r.ZScore = &z
				r.Anomaly = math.Abs(z) > 2
			}
		}
	}
	w.values[w.next] = x
	w.next = (w.next + 1) % len(w.values)
	if w.count < len(w.values) {
		w.count++
	}
	return r
}
