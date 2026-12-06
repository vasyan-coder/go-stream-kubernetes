package analytics

import (
	"math"
	"testing"
	"time"
)

func near(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-10 {
		t.Fatalf("got %.16g want %.16g", got, want)
	}
}
func TestWelfordPopulationVariance(t *testing.T) {
	mean, std := Moments([]float64{2, 4, 4, 4, 5, 5, 7, 9})
	near(t, mean, 5)
	near(t, std, 2)
}
func TestWarmupAndNoFutureLeak(t *testing.T) {
	previous := make([]Event, WindowSize)
	for i := range previous {
		previous[i] = Event{CPU: 39 + 2*float64(i%2), RPS: 390 + 20*float64(i%2)}
	}
	current := Event{CPU: 90, RPS: 900}
	a := Assess(previous, current)
	if a.Warmup || !a.Anomaly.Any || !a.Anomaly.CPU || !a.Anomaly.RPS {
		t.Fatalf("unexpected assessment: %+v", a)
	}
	near(t, a.Forecast.CPU, 40)
	near(t, a.Forecast.RPS, 400)
	near(t, a.StdDev.CPU, 1)
	near(t, a.StdDev.RPS, 10)
	if a := Assess(previous[:49], current); !a.Warmup || a.Anomaly.Any || a.ZScore.CPU != nil {
		t.Fatalf("warmup marked anomaly: %+v", a)
	}
}
func TestStrictThresholdAndZeroVariance(t *testing.T) {
	for _, v := range []float64{-2, 2} {
		z, flag := score(v, 0, 1)
		if flag || z == nil {
			t.Fatal("exactly two sigma must not be anomalous")
		}
	}
	if _, flag := score(2.00001, 0, 1); !flag {
		t.Fatal("strict exceedance missed")
	}
	if z, flag := score(40, 40, 0); flag || z == nil || *z != 0 {
		t.Fatal("constant sample marked anomalous")
	}
	if z, flag := score(41, 40, 0); !flag || z != nil {
		t.Fatal("zero variance change must have null score and anomaly flag")
	}
}
func TestFiniteExtremeRPS(t *testing.T) {
	mean, std := Moments([]float64{0, math.MaxFloat64})
	if math.IsInf(mean, 0) || math.IsInf(std, 0) || math.IsNaN(std) {
		t.Fatalf("overflow: %g %g", mean, std)
	}
}
func TestValidation(t *testing.T) {
	valid := Event{DeviceID: "sensor_1", Timestamp: time.Now(), CPU: 40, RPS: 400}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, event := range []Event{{Timestamp: time.Now(), CPU: -1}, {Timestamp: time.Now(), CPU: 101}, {Timestamp: time.Now(), RPS: -1}, {Timestamp: time.Now(), RPS: math.Inf(1)}, {DeviceID: "a{b}", Timestamp: time.Now()}, {CPU: 40, RPS: 400}} {
		if event.Validate() == nil {
			t.Fatalf("accepted invalid event: %+v", event)
		}
	}
}
