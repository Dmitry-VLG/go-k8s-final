// Command evaluate measures the analytics on reproducible synthetic observations.
package main

import (
	"fmt"
	"math"
	"math/rand"

	"example.com/go-k8s-final/internal/analytics"
)

func main() {
	const warmup, total = 50, 10000
	rng := rand.New(rand.NewSource(42))
	w := analytics.NewWindow(50)
	var correct, predictions, tp, fn, fp, tn int
	var absolutePercentageError float64
	for i := 0; i < warmup+total; i++ {
		// Stable background near 50, with a labelled outlier every 50 events.
		outlier := i >= warmup && (i-warmup)%50 == 0
		value := 50 + rng.NormFloat64()*2
		if outlier {
			value += 15
		}
		r := w.Observe(value)
		if !r.Ready {
			continue
		}
		if outlier {
			if r.Anomaly {
				tp++
			} else {
				fn++
			}
		} else {
			if r.Anomaly {
				fp++
			} else {
				tn++
			}
		}
		// Forecast accuracy is measured on ordinary values only, within 10%.
		if !outlier {
			predictions++
			percentageError := math.Abs(value-r.Mean) / math.Abs(value)
			absolutePercentageError += percentageError
			if percentageError <= 0.10 {
				correct++
			}
		}
	}
	fmt.Printf("seed=42; normal N(50,2), every 50th event adds 15; window=50; evaluation=%d\n", total)
	fmt.Printf("forecast within 10%% (normal values): %d/%d = %.2f%%\n", correct, predictions, 100*float64(correct)/float64(predictions))
	fmt.Printf("normal values MAPE: %.2f%%\n", 100*absolutePercentageError/float64(predictions))
	fmt.Printf("anomaly TP=%d FN=%d FP=%d TN=%d\n", tp, fn, fp, tn)
	fmt.Printf("anomaly recall: %.2f%%; false positive rate: %.2f%%\n", 100*float64(tp)/float64(tp+fn), 100*float64(fp)/float64(fp+tn))
}
