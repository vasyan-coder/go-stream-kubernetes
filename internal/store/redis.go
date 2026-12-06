package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go-stream-kubernetes/internal/analytics"
)

var ErrDeviceLimit = errors.New("maximum number of devices reached")

// No TTL is assigned to authoritative history/revision/registry keys.
// Redis volatile-lru may evict derived cache entries without erasing history.
var appendScript = redis.NewScript(`
if redis.call('SISMEMBER', KEYS[3], ARGV[2]) == 0 then
  if redis.call('SCARD', KEYS[3]) >= tonumber(ARGV[3]) then
    return redis.error_reply('DEVICE_LIMIT')
  end
  redis.call('SADD', KEYS[3], ARGV[2])
end
local previous = redis.call('LRANGE', KEYS[1], 0, -1)
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -50, -1)
local revision = redis.call('INCR', KEYS[2])
return {revision, previous}
`)

var snapshotScript = redis.NewScript(`
local revision = redis.call('GET', KEYS[2]) or '0'
if ARGV[1] == '1' then
  local cache_revision = redis.call('GET', KEYS[4])
  if cache_revision == revision then
    local cached = redis.call('GET', KEYS[3])
    if cached then return {revision, cached, {}} end
  end
end
return {revision, false, redis.call('LRANGE', KEYS[1], 0, -1)}
`)

// Compare-and-set prevents a slower replica from installing a stale result
// after another replica has appended a newer event.
var cacheScript = redis.NewScript(`
if (redis.call('GET', KEYS[1]) or '0') ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
redis.call('SET', KEYS[3], ARGV[1], 'PX', ARGV[3])
return 1
`)

type Snapshot struct {
	Revision int64
	Window   []analytics.Event
	Cached   []byte
}
type Store struct {
	client     *redis.Client
	ttl        time.Duration
	maxDevices int
}

func New(client *redis.Client, ttl time.Duration, maxDevices int) *Store {
	return &Store{client: client, ttl: ttl, maxDevices: maxDevices}
}
func (s *Store) Ping(ctx context.Context) error { return s.client.Ping(ctx).Err() }
func (s *Store) Close() error                   { return s.client.Close() }

func keys(device string) (history, revision, cache, cacheRevision string) {
	prefix := "stream:{" + device + "}:"
	return prefix + "window", prefix + "revision", prefix + "analysis", prefix + "analysis_revision"
}

func number(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("unexpected Redis revision type %T", v)
	}
}
func decodeWindow(v any) ([]analytics.Event, error) {
	rows, ok := v.([]interface{})
	if !ok {
		return nil, fmt.Errorf("unexpected Redis window type %T", v)
	}
	window := make([]analytics.Event, len(rows))
	for i, row := range rows {
		raw, ok := row.(string)
		if !ok {
			return nil, errors.New("invalid event data in Redis")
		}
		if err := json.Unmarshal([]byte(raw), &window[i]); err != nil {
			return nil, fmt.Errorf("decode Redis event: %w", err)
		}
	}
	return window, nil
}

func (s *Store) Append(ctx context.Context, event analytics.Event) (Snapshot, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return Snapshot{}, err
	}
	history, revision, _, _ := keys(event.DeviceID)
	result, err := appendScript.Run(ctx, s.client, []string{history, revision, "stream:devices"}, data, event.DeviceID, s.maxDevices).Slice()
	if err != nil {
		if strings.Contains(err.Error(), "DEVICE_LIMIT") {
			return Snapshot{}, ErrDeviceLimit
		}
		return Snapshot{}, err
	}
	if len(result) != 2 {
		return Snapshot{}, errors.New("invalid append response")
	}
	version, err := number(result[0])
	if err != nil {
		return Snapshot{}, err
	}
	window, err := decodeWindow(result[1])
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Revision: version, Window: window}, nil
}

func (s *Store) Snapshot(ctx context.Context, device string, useCache bool) (Snapshot, error) {
	history, revision, cache, cacheRevision := keys(device)
	mode := "0"
	if useCache {
		mode = "1"
	}
	result, err := snapshotScript.Run(ctx, s.client, []string{history, revision, cache, cacheRevision}, mode).Slice()
	if err != nil {
		return Snapshot{}, err
	}
	if len(result) != 3 {
		return Snapshot{}, errors.New("invalid snapshot response")
	}
	version, err := number(result[0])
	if err != nil {
		return Snapshot{}, err
	}
	if cached, ok := result[1].(string); ok {
		return Snapshot{Revision: version, Cached: []byte(cached)}, nil
	}
	window, err := decodeWindow(result[2])
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Revision: version, Window: window}, nil
}

func (s *Store) Cache(ctx context.Context, device string, revision int64, data []byte) (bool, error) {
	_, version, cache, cacheRevision := keys(device)
	result, err := cacheScript.Run(ctx, s.client, []string{version, cache, cacheRevision}, strconv.FormatInt(revision, 10), data, s.ttl.Milliseconds()).Int()
	return result == 1, err
}
