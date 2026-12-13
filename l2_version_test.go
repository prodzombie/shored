package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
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

func TestVersionedEarlyRefresh(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		clock := fakeclock.New(time.Unix(1, 0))
		store := &versionStore{version: "start"}
		c, _, done := newLoggedCache(shored.WithClock(clock), shored.WithL2(store))
		ctx := t.Context()
		if err := c.Set(ctx, "k", 1, shored.WithTTL(time.Minute), shored.WithRefreshAfter(0.5)); err != nil {
			t.Fatal(err)
		}
		clock.Advance(31 * time.Second)
		g := newGate()
		if got, err := c.GetOrLoad(ctx, "k", g.loader(2, nil)); err != nil || got != 1 {
			t.Fatalf("early hit = %d, %v", got, err)
		}
		receive(t, g.started, "source")
		if reads := store.reads.Load(); reads != 1 {
			t.Errorf("before refresh: %d version lookups, want 1", reads)
		}
		want := 2
		if conflict {
			store.version = "replaced"
			want = 3
			if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("3"), ExpiresAt: clock.Now().Add(time.Minute)}); err != nil {
				t.Fatal(err)
			}
		}
		close(g.release)
		receive(t, done, "refresh")
		peer := shored.New[int](shored.WithClock(clock), shored.WithL2(store))
		if got, ok, err := peer.Get(ctx, "k"); err != nil || !ok || got != want {
			t.Errorf("peer got %d, %t, %v; want %d", got, ok, err, want)
		}
		c.Close()
	}
}

type slowPublication struct {
	memoryStore
	*gate
}

func (s *slowPublication) Set(ctx context.Context, key string, e shored.L2Entry) error {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return s.memoryStore.Set(ctx, key, e)
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *slowPublication) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	e, ok, err := s.Get(ctx, key)
	return e, "initial", ok, err
}
func (s *slowPublication) SetIfVersion(ctx context.Context, key string, e shored.L2Entry, v string) (bool, error) {
	err := s.Set(ctx, key, e)
	return err == nil, err
}

func TestL2PublicationRespectsLifetime(t *testing.T) {
	for _, mode := range []string{"plain", "conditional"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			store := &slowPublication{gate: newGate()}
			defer close(store.release)
			var adapter shored.L2Store = store
			if mode == "plain" {
				adapter = struct{ shored.L2Store }{store}
			}
			clock := fakeclock.New(time.Unix(1, 0))
			c, _, done := newLoggedCache(shored.WithClock(clock), shored.WithL2(adapter))
			defer c.Close()
			call := getOrLoadAsync(ctx, c, "k", func(context.Context) (int, error) { return 1, nil }, shored.WithLoadLifetime(time.Second))
			receive(t, store.started, "publication")
			if clock.Pending() != 1 {
				t.Fatal("load lifetime stopped before publication returned")
			}
			clock.Advance(time.Second)
			if got := receive(t, call, "timeout"); got.err != shored.ErrLoadTimeout {
				t.Fatalf("caller got %+v", got)
			}
			receive(t, done, "write canceled")
			if _, ok, err := c.Get(ctx, "k"); err != nil || ok {
				t.Errorf("expired publication left a hit: %t, %v", ok, err)
			}
			if _, err := c.GetOrLoad(ctx, "k", failingLoader); err != errDatabaseDown {
				t.Errorf("new caller joined expired run: %v", err)
			}
		})
	}
}
