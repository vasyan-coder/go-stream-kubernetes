package main

import (
	"reflect"
	"testing"
)

func TestDeterministicEvaluationIncludesSpikes(t *testing.T) {
	a, b := evaluate(10000, 42), evaluate(10000, 42)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("evaluation is not reproducible")
	}
	if a.Warmup != 50 || a.Evaluated != 9950 || a.EvaluatedNormal+a.EvaluatedSpikes != 9950 {
		t.Fatalf("invalid denominators: %+v", a)
	}
	if a.Confusion.TP+a.Confusion.FN != a.EvaluatedSpikes || a.Confusion.TN+a.Confusion.FP != a.EvaluatedNormal {
		t.Fatal("confusion totals differ")
	}
	if a.JointAccuracy >= a.NormalJointAccuracy {
		t.Fatal("all-event score seems to exclude spikes")
	}
	if !a.TargetsMet {
		t.Fatalf("targets not met on fixed data: %+v", a)
	}
}
