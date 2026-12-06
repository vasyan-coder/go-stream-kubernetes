package analytics

import (
	"errors"
	"math"
	"regexp"
	"time"
)

const WindowSize = 50
const Threshold = 2.0

var devicePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

type Event struct {
	DeviceID  string    `json:"device_id"`
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

func DeviceID(id string) (string, error) {
	if id == "" {
		id = "default"
	}
	if !devicePattern.MatchString(id) {
		return "", errors.New("device_id must contain 1–64 ASCII letters, digits, underscores or hyphens")
	}
	return id, nil
}

func (e Event) Validate() error {
	if _, err := DeviceID(e.DeviceID); err != nil {
		return err
	}
	if e.Timestamp.IsZero() {
		return errors.New("timestamp must be a nonzero RFC3339 timestamp")
	}
	if math.IsNaN(e.CPU) || math.IsInf(e.CPU, 0) || e.CPU < 0 || e.CPU > 100 {
		return errors.New("cpu must be between 0 and 100")
	}
	if math.IsNaN(e.RPS) || math.IsInf(e.RPS, 0) || e.RPS < 0 {
		return errors.New("rps must be finite and nonnegative")
	}
	return nil
}

type Values struct {
	CPU float64 `json:"cpu"`
	RPS float64 `json:"rps"`
}
type Scores struct {
	CPU *float64 `json:"cpu"`
	RPS *float64 `json:"rps"`
}
type Flags struct {
	CPU bool `json:"cpu"`
	RPS bool `json:"rps"`
	Any bool `json:"any"`
}
type Summary struct {
	Count  int    `json:"count"`
	Ready  bool   `json:"ready"`
	Mean   Values `json:"mean"`
	StdDev Values `json:"stddev"`
}

type Assessment struct {
	PreviousCount int    `json:"previous_count"`
	Warmup        bool   `json:"warmup"`
	Forecast      Values `json:"forecast"`
	StdDev        Values `json:"stddev"`
	ZScore        Scores `json:"z_score"`
	Anomaly       Flags  `json:"anomaly"`
}

// Moments applies Welford's population-variance recurrence. Scaling to [0,1]
// prevents squared intermediate values from overflowing for finite RPS inputs.
func Moments(values []float64) (mean, stddev float64) {
	if len(values) == 0 {
		return 0, 0
	}
	scale := 0.0
	for _, v := range values {
		scale = math.Max(scale, math.Abs(v))
	}
	if scale == 0 {
		return 0, 0
	}
	m2 := 0.0
	for i, v := range values {
		x := v / scale
		delta := x - mean
		mean += delta / float64(i+1)
		m2 += delta * (x - mean)
	}
	mean *= scale
	stddev = math.Sqrt(math.Max(0, m2/float64(len(values)))) * scale
	return mean, stddev
}

func Summarize(window []Event) Summary {
	if len(window) > WindowSize {
		window = window[len(window)-WindowSize:]
	}
	cpu := make([]float64, len(window))
	rps := make([]float64, len(window))
	for i, e := range window {
		cpu[i] = e.CPU
		rps[i] = e.RPS
	}
	meanCPU, stdCPU := Moments(cpu)
	meanRPS, stdRPS := Moments(rps)
	return Summary{Count: len(window), Ready: len(window) == WindowSize, Mean: Values{meanCPU, meanRPS}, StdDev: Values{stdCPU, stdRPS}}
}

// A zero-variance history has no finite z-score for a different next value.
// JSON null represents that undefined/infinite score; the anomaly flag is true.
func score(value, mean, stddev float64) (*float64, bool) {
	if stddev == 0 {
		if value == mean {
			zero := 0.0
			return &zero, false
		}
		return nil, true
	}
	z := (value - mean) / stddev
	if math.IsInf(z, 0) {
		return nil, true
	}
	return &z, math.Abs(z) > Threshold
}

// Assess never includes current in the reference window: the forecast and
// anomaly decision depend exclusively on the previous accepted events.
func Assess(previous []Event, current Event) Assessment {
	s := Summarize(previous)
	a := Assessment{PreviousCount: s.Count, Warmup: !s.Ready, Forecast: s.Mean, StdDev: s.StdDev}
	if !s.Ready {
		return a
	}
	a.ZScore.CPU, a.Anomaly.CPU = score(current.CPU, s.Mean.CPU, s.StdDev.CPU)
	a.ZScore.RPS, a.Anomaly.RPS = score(current.RPS, s.Mean.RPS, s.StdDev.RPS)
	a.Anomaly.Any = a.Anomaly.CPU || a.Anomaly.RPS
	return a
}
