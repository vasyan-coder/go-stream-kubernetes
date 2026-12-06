package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"time"

	"go-stream-kubernetes/internal/analytics"
)

type confusion struct {
	TP int `json:"true_positive"`
	FP int `json:"false_positive"`
	TN int `json:"true_negative"`
	FN int `json:"false_negative"`
}
type report struct {
	Events              int              `json:"events"`
	Seed                int64            `json:"seed"`
	SpikeProbability    float64          `json:"spike_probability"`
	Window              int              `json:"window_size"`
	Threshold           float64          `json:"threshold_sigma"`
	Warmup              int              `json:"warmup_excluded"`
	Evaluated           int              `json:"evaluated"`
	EvaluatedNormal     int              `json:"evaluated_normal"`
	EvaluatedSpikes     int              `json:"evaluated_spikes"`
	Method              string           `json:"prediction_score_definition"`
	JointAccuracy       float64          `json:"prediction_joint_accuracy_percent_all"`
	NormalJointAccuracy float64          `json:"prediction_joint_accuracy_percent_normal"`
	MAE                 analytics.Values `json:"prediction_mae_all"`
	MAPE                analytics.Values `json:"prediction_mape_percent_all"`
	Confusion           confusion        `json:"confusion_matrix"`
	FPR                 float64          `json:"false_positive_rate_percent"`
	Precision           float64          `json:"precision_percent"`
	Recall              float64          `json:"recall_percent"`
	DetectionAccuracy   float64          `json:"detection_accuracy_percent"`
	TargetsMet          bool             `json:"prediction_gt70_and_fpr_lt10"`
}

func percent(n, d int) float64 {
	if d == 0 {
		return 0
	}
	return 100 * float64(n) / float64(d)
}
func evaluate(count int, seed int64) report {
	rng := rand.New(rand.NewSource(seed))
	r := report{Events: count, Seed: seed, SpikeProbability: .02, Window: analytics.WindowSize, Threshold: analytics.Threshold, Method: "All events after 50-event warmup; forecast uses previous 50 events only. Correct iff |CPU forecast-actual| <= 5 percentage points AND |RPS forecast-actual| <= max(20, 0.10*actual RPS). Normal-only score is supplementary."}
	window := make([]analytics.Event, 0, analytics.WindowSize)
	correct, normalCorrect := 0, 0
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < count; i++ {
		z := rng.NormFloat64()
		spike := rng.Float64() < r.SpikeProbability
		cpu := math.Min(100, math.Max(0, 40+z))
		rps := math.Max(0, 400+10*z)
		if spike {
			cpu = 90
			rps = 900
		}
		event := analytics.Event{DeviceID: "synthetic", Timestamp: start.Add(time.Duration(i) * time.Second), CPU: cpu, RPS: rps}
		assessment := analytics.Assess(window, event)
		if assessment.Warmup {
			r.Warmup++
		} else {
			r.Evaluated++
			cpuError := math.Abs(assessment.Forecast.CPU - event.CPU)
			rpsError := math.Abs(assessment.Forecast.RPS - event.RPS)
			r.MAE.CPU += cpuError
			r.MAE.RPS += rpsError
			r.MAPE.CPU += 100 * cpuError / event.CPU
			r.MAPE.RPS += 100 * rpsError / event.RPS
			joint := cpuError <= 5 && rpsError <= math.Max(20, .1*event.RPS)
			if joint {
				correct++
			}
			if spike {
				r.EvaluatedSpikes++
				if assessment.Anomaly.Any {
					r.Confusion.TP++
				} else {
					r.Confusion.FN++
				}
			} else {
				r.EvaluatedNormal++
				if joint {
					normalCorrect++
				}
				if assessment.Anomaly.Any {
					r.Confusion.FP++
				} else {
					r.Confusion.TN++
				}
			}
		}
		if len(window) == analytics.WindowSize {
			copy(window, window[1:])
			window[len(window)-1] = event
		} else {
			window = append(window, event)
		}
	}
	r.JointAccuracy = percent(correct, r.Evaluated)
	r.NormalJointAccuracy = percent(normalCorrect, r.EvaluatedNormal)
	if r.Evaluated > 0 {
		n := float64(r.Evaluated)
		r.MAE.CPU /= n
		r.MAE.RPS /= n
		r.MAPE.CPU /= n
		r.MAPE.RPS /= n
	}
	r.FPR = percent(r.Confusion.FP, r.Confusion.FP+r.Confusion.TN)
	r.Precision = percent(r.Confusion.TP, r.Confusion.TP+r.Confusion.FP)
	r.Recall = percent(r.Confusion.TP, r.Confusion.TP+r.Confusion.FN)
	r.DetectionAccuracy = percent(r.Confusion.TP+r.Confusion.TN, r.Evaluated)
	r.TargetsMet = r.JointAccuracy > 70 && r.FPR < 10
	return r
}

func main() {
	count := flag.Int("events", 10000, "number of synthetic events, >50")
	seed := flag.Int64("seed", 42, "deterministic random seed")
	flag.Parse()
	if *count <= 50 || *count > 10000000 {
		fmt.Fprintln(os.Stderr, "events must be between 51 and 10000000")
		os.Exit(2)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(evaluate(*count, *seed)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
