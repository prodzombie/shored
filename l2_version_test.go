package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

// Tests change the version only while the loader is stopped at a gate.
type versionStore struct {
	memoryStore
	version string
}

func (s *versionStore) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	e, ok, err := s.Get(ctx, key)
	return e, s.version, ok, err
}

func (s *versionStore) SetIfVersion(ctx context.Context, key string, e shored.L2Entry, version string) (bool, error) {
	if version != s.version || version == "" {
		return false, nil
	}
	return true, s.Set(ctx, key, e)
}

func TestLoaderRespectsL2Version(t *testing.T) {
	for _, tc := range []struct {
		name       string
		want, sets int
	}{
		{"unchanged", 42, 1}, {"missed notification", 7, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := &versionStore{version: "start"}
			joined := make(chan struct{})
			c, log, finished := newLoggedCache(shored.WithL2(store), shored.WithOnJoin(func() { close(joined) }))
			defer c.Close()
			g := newGate()
			first := getOrLoadAsync(ctx, c, "key", g.loader(42, nil))
			receive(t, g.started, "loader")
			second := getOrLoadAsync(ctx, c, "key", failingLoader)
			receive(t, joined, "second caller")
			if tc.sets == 0 {
				store.version = "new"
				if err := store.Set(ctx, "key", shored.L2Entry{Value: []byte("7"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
			}
			close(g.release)
			for _, call := range []<-chan result{first, second} {
				if got := receive(t, call, "loader result"); got.err != nil || got.value != 42 {
					t.Fatalf("caller got %+v", got)
				}
			}
			receive(t, finished, "completion")
			if got := len(log.only("Set")); got != tc.sets {
				t.Errorf("Set events = %d, want %d", got, tc.sets)
			}
			peer := shored.New[int](shored.WithL2(store))
			for _, node := range []*shored.Cache[int]{c, peer} {
				if got, ok, err := node.Get(ctx, "key"); err != nil || !ok || got != tc.want {
					t.Errorf("Get = (%d, %t, %v), want %d", got, ok, err, tc.want)
				}
			}
		})
	}
}
