// Package l2redis connects Shored caches to a shared Redis database.
package l2redis

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/prodzombie/shored"
	"github.com/redis/go-redis/v9"
)

// Store holds entries for one namespace. Use the same namespace and
// JSON value type on all nodes sharing these entries.
type Store struct {
	client redis.UniversalClient
	prefix string
	origin string
}

// New creates one node's store. Use a separate Store for each cache,
// even when sharing the same caller-owned go-redis client.
func New(client redis.UniversalClient, namespace string) *Store {
	return &Store{client: client, origin: rand.Text(), prefix: "shored:" + strconv.Itoa(len(namespace)) + ":" + namespace + ":"}
}

// Get reads an entry without extending its lifetime.
func (s *Store) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	data, err := s.client.Get(ctx, s.prefix+key).Result()
	if err == redis.Nil {
		return shored.L2Entry{}, false, nil
	}
	e, _, ok, err := decode(data, err)
	return e, ok, err
}

func decode(data string, err error) (shored.L2Entry, string, bool, error) {
	var e shored.L2Entry
	if err != nil {
		return e, "", false, err
	}
	version, payload, ok := strings.Cut(data, "\n")
	if !ok || version == "" {
		return e, "", false, errors.New("l2redis: malformed version")
	}
	if payload == "" {
		return e, version, false, nil
	}
	if err := json.Unmarshal([]byte(payload), &e); err != nil {
		return e, "", false, err
	}
	if len(e.Value) == 0 || e.ExpiresAt.IsZero() {
		return shored.L2Entry{}, "", false, errors.New("l2redis: missing value or expiry")
	}
	return e, version, true, nil
}

// A miss needs an identity too. Keep it for five minutes so an abandoned
// load cannot leak keys. Losing the reservation makes a late write fail.
var reserve = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if current then return current end
redis.call('SET', KEYS[1], ARGV[1], 'EX', 300)
return ARGV[1]`)

// GetForLoad atomically reads the value and the version a loader must
// present to replace it, including on a miss.
func (s *Store) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	return decode(reserve.Run(ctx, s.client, []string{s.prefix + key}, rand.Text()+"\n").Text())
}

var write = redis.NewScript(`
if ARGV[1] ~= '' then
    local old = redis.call('GET', KEYS[1])
    if not old or string.sub(old, 1, #ARGV[1]+1) ~= ARGV[1] .. '\n' then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2], 'PXAT', ARGV[3])
redis.call('PUBLISH', ARGV[4], ARGV[5])
return 1`)

// Set stores the absolute deadline with the value. Redis drops the key
// at the first whole millisecond after Shored's inclusive deadline.
func (s *Store) Set(ctx context.Context, key string, e shored.L2Entry) error {
	_, err := s.store(ctx, key, e, "")
	return err
}

// SetIfVersion returns false when another mutation or eviction has
// invalidated the version obtained by GetForLoad.
func (s *Store) SetIfVersion(ctx context.Context, key string, e shored.L2Entry, version string) (bool, error) {
	if version == "" {
		return false, nil
	}
	return s.store(ctx, key, e, version)
}

func (s *Store) store(ctx context.Context, key string, e shored.L2Entry, version string) (bool, error) {
	data, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	return write.Run(ctx, s.client, []string{s.prefix + key}, version, rand.Text()+"\n"+string(data),
		e.ExpiresAt.UnixMilli()+1, s.prefix, s.message(shored.L2Set, key)).Bool()
}

var invalidate = redis.NewScript(`
redis.call('DEL',KEYS[1])
return redis.call('PUBLISH',ARGV[1],ARGV[2])`)

// Delete removes the shared entry.
func (s *Store) Delete(ctx context.Context, key string) error {
	return invalidate.Run(ctx, s.client, []string{s.prefix + key}, s.prefix, s.message(shored.L2Delete, key)).Err()
}

// Expire removes the shared entry but preserves peers' stale fallbacks.
func (s *Store) Expire(ctx context.Context, key string) error {
	return invalidate.Run(ctx, s.client, []string{s.prefix + key}, s.prefix, s.message(shored.L2Expire, key)).Err()
}
