// Package l2redis connects Shored caches to a shared Redis database.
package l2redis

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/prodzombie/shored"
	"github.com/redis/go-redis/v9"
)

// Store holds entries for one namespace. Use the same namespace and
// JSON value type on all nodes sharing these entries.
type Store struct {
	client redis.UniversalClient
	prefix string
}

// New uses an existing go-redis client. The caller owns the client.
func New(client redis.UniversalClient, namespace string) *Store {
	return &Store{client: client, prefix: "shored:" + strconv.Itoa(len(namespace)) + ":" + namespace + ":"}
}

// Get reads an entry without extending its lifetime.
func (s *Store) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	var e shored.L2Entry
	data, err := s.client.Get(ctx, s.prefix+key).Bytes()
	if err == redis.Nil {
		return e, false, nil
	}
	if err != nil {
		return e, false, err
	}
	err = json.Unmarshal(data, &e)
	return e, err == nil, err
}

// Set stores the absolute deadline with the value. Redis drops the key
// at the first whole millisecond after Shored's inclusive deadline.
func (s *Store) Set(ctx context.Context, key string, e shored.L2Entry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.client.Do(ctx, "SET", s.prefix+key, data, "PXAT", e.ExpiresAt.UnixMilli()+1).Err()
}

// Delete removes the shared entry.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.Del(ctx, s.prefix+key).Err()
}
