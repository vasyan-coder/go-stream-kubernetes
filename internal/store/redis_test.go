package store

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go-stream-kubernetes/internal/analytics"
)

func testStore(t *testing.T, mini *miniredis.Miniredis, max int) *Store {
	t.Helper()
	s := New(redis.NewClient(&redis.Options{Addr: mini.Addr(), MaxRetries: -1, PoolSize: 8}), 30*time.Second, max)
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func event(device string, value int) analytics.Event {
	return analytics.Event{DeviceID: device, Timestamp: time.Unix(int64(value), 0).UTC(), CPU: 40, RPS: float64(value)}
}

func TestAtomicAppendAcrossTwoClients(t *testing.T) {
	mini := miniredis.RunT(t)
	clients := []*Store{testStore(t, mini, 1000), testStore(t, mini, 1000)}
	type item struct {
		snapshot Snapshot
		event    analytics.Event
	}
	const total = 200
	out := make(chan item, total)
	var wg sync.WaitGroup
	for i := 1; i <= total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			e := event("same-device", i)
			snapshot, err := clients[i%2].Append(context.Background(), e)
			if err != nil {
				t.Error(err)
				return
			}
			out <- item{snapshot, e}
		}(i)
	}
	wg.Wait()
	close(out)
	byRevision := map[int64]item{}
	for it := range out {
		if _, exists := byRevision[it.snapshot.Revision]; exists {
			t.Fatal("duplicate revision")
		}
		byRevision[it.snapshot.Revision] = it
	}
	if len(byRevision) != total {
		t.Fatalf("accepted %d events", len(byRevision))
	}
	for revision := int64(1); revision <= total; revision++ {
		it := byRevision[revision]
		start := revision - analytics.WindowSize
		if start < 1 {
			start = 1
		}
		want := make([]analytics.Event, 0, analytics.WindowSize)
		for old := start; old < revision; old++ {
			want = append(want, byRevision[old].event)
		}
		if !reflect.DeepEqual(it.snapshot.Window, want) {
			t.Fatalf("revision %d did not observe the exact previous window", revision)
		}
	}
	last, err := clients[0].Snapshot(context.Background(), "same-device", false)
	if err != nil {
		t.Fatal(err)
	}
	if last.Revision != total || len(last.Window) != 50 {
		t.Fatalf("invalid final snapshot: %+v", last)
	}
}

func TestCacheRevisionCASBypassAndExpiry(t *testing.T) {
	mini := miniredis.RunT(t)
	first := testStore(t, mini, 1000)
	second := testStore(t, mini, 1000)
	ctx := context.Background()
	if _, err := first.Append(ctx, event("sensor", 1)); err != nil {
		t.Fatal(err)
	}
	before, err := first.Snapshot(ctx, "sensor", true)
	if err != nil {
		t.Fatal(err)
	}
	if before.Revision != 1 || len(before.Cached) != 0 || len(before.Window) != 1 {
		t.Fatal("expected miss with snapshot")
	}
	if ok, err := first.Cache(ctx, "sensor", 1, []byte(`{"revision":1}`)); err != nil || !ok {
		t.Fatalf("cache: %v %v", ok, err)
	}
	hit, err := second.Snapshot(ctx, "sensor", true)
	if err != nil {
		t.Fatal(err)
	}
	if string(hit.Cached) != `{"revision":1}` || len(hit.Window) != 0 {
		t.Fatal("hit must return body without the history")
	}
	bypass, err := second.Snapshot(ctx, "sensor", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(bypass.Cached) != 0 || len(bypass.Window) != 1 {
		t.Fatal("cache=0 did not bypass derived cache")
	}
	if _, err := second.Append(ctx, event("sensor", 2)); err != nil {
		t.Fatal(err)
	}
	newer, err := first.Snapshot(ctx, "sensor", true)
	if err != nil {
		t.Fatal(err)
	}
	if newer.Revision != 2 || len(newer.Cached) != 0 || len(newer.Window) != 2 {
		t.Fatal("stale cached value was served")
	}
	if ok, err := first.Cache(ctx, "sensor", 1, []byte(`{"revision":1}`)); err != nil || ok {
		t.Fatal("stale writer was not rejected")
	}
	if ok, err := second.Cache(ctx, "sensor", 2, []byte(`{"revision":2}`)); err != nil || !ok {
		t.Fatal(err)
	}
	mini.FastForward(31 * time.Second)
	expired, err := first.Snapshot(ctx, "sensor", true)
	if err != nil {
		t.Fatal(err)
	}
	if expired.Revision != 2 || len(expired.Window) != 2 || len(expired.Cached) != 0 {
		t.Fatal("cache expiry lost authoritative state")
	}
}

func TestDeviceLimitDoesNotBlockExistingDevice(t *testing.T) {
	mini := miniredis.RunT(t)
	s := testStore(t, mini, 2)
	ctx := context.Background()
	for _, device := range []string{"one", "two"} {
		if _, err := s.Append(ctx, event(device, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Append(ctx, event("three", 1)); !errors.Is(err, ErrDeviceLimit) {
		t.Fatalf("device limit: %v", err)
	}
	if snapshot, err := s.Append(ctx, event("one", 2)); err != nil || snapshot.Revision != 2 {
		t.Fatalf("existing device: %+v %v", snapshot, err)
	}
	if snapshot, err := s.Snapshot(ctx, "three", false); err != nil || snapshot.Revision != 0 {
		t.Fatal("rejected device has state")
	}
}
