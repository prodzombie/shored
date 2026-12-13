package l2redis_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
	"github.com/prodzombie/shored/l2redis"
	"github.com/redis/go-redis/v9"
)

// Start an isolated server with no TCP listener or persistent files.
func server(t testing.TB) func() *redis.Client {
	t.Helper()
	bin := os.Getenv("REDIS_SERVER")
	if bin == "" {
		var err error
		bin, err = exec.LookPath("redis-server")
		if err != nil {
			t.Skip("set REDIS_SERVER or install redis-server for Redis integration tests")
		}
	}
	dir := t.TempDir()
	socket := filepath.Join(dir, "r.sock")
	cmd := exec.Command(bin, "--port", "0", "--unixsocket", socket,
		"--dir", dir, "--save", "", "--appendonly", "no")
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	client := func() *redis.Client {
		c := redis.NewClient(&redis.Options{Network: "unix", Addr: socket, MaxRetries: -1})
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(socket); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if err := client().Ping(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	return client
}

func cache[V any](t *testing.T, store shored.L2Store, opts ...shored.Option) *shored.Cache[V] {
	t.Helper()
	c := shored.New[V](append(opts, shored.WithL2(store))...)
	t.Cleanup(func() { c.Close(); <-c.Done() })
	return c
}

func TestRedisSharedEntry(t *testing.T) {
	ctx := context.Background()
	client := server(t)
	now := time.Now().UTC()
	clock := fakeclock.New(now)
	type item struct {
		Name string
		N    int
	}
	key, want := "a:/\x00\xff", item{"pear", 9}
	writer := cache[item](t, l2redis.New(client(), "fruit"), shored.WithClock(clock))
	peer := l2redis.New(client(), "fruit")
	other := l2redis.New(client(), "fruit:a")
	if err := writer.Set(ctx, key, want, shored.WithTTL(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := other.Get(ctx, "/\x00\xff"); err != nil || ok {
		t.Fatalf("namespace leak: hit %t, %v", ok, err)
	}
	reader := cache[item](t, peer, shored.WithClock(clock))
	clock.Advance(time.Minute)
	if got, ok, err := reader.Get(ctx, key); err != nil || !ok || got != want {
		t.Fatalf("at deadline: (%+v, %t, %v)", got, ok, err)
	}
	clock.Advance(time.Nanosecond)
	if _, ok, err := reader.Get(ctx, key); err != nil || ok {
		t.Fatalf("past deadline: hit %t, %v", ok, err)
	}
	if err := writer.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := peer.Get(ctx, key); err != nil || ok {
		t.Fatalf("after Delete: hit %t, %v", ok, err)
	}
}

func TestRedisLoadVersion(t *testing.T) {
	client := server(t)
	a, b := l2redis.New(client(), "version"), l2redis.New(client(), "version")
	ctx := t.Context()
	key := "k"
	value := func(v string) shored.L2Entry {
		return shored.L2Entry{
			Value: []byte(v), ExpiresAt: time.Now().Add(time.Minute),
		}
	}
	read := func(s *l2redis.Store, want string) string {
		t.Helper()
		e, v, ok, err := s.GetForLoad(ctx, key)
		if err != nil || v == "" || ok != (want != "") || string(e.Value) != want {
			t.Fatalf("GetForLoad = %s, %q, %t, %v; want %q and a version", e.Value, v, ok, err, want)
		}
		return v
	}
	write := func(version string, want bool) {
		t.Helper()
		if ok, err := a.SetIfVersion(ctx, key, value("1"), version); err != nil || ok != want {
			t.Fatalf("SetIfVersion(%q) = %t, %v; want %t", version, ok, err, want)
		}
	}
	start := read(a, "")
	if v := read(b, ""); v != start {
		t.Fatalf("concurrent miss versions differ: %q, %q", start, v)
	}
	if _, ok, err := b.Get(ctx, key); err != nil || ok {
		t.Fatalf("reservation visible: %t, %v", ok, err)
	}
	write(start, true)
	write(start, false)
	old := read(a, "1")
	if err := b.Set(ctx, key, value("2")); err != nil {
		t.Fatal(err)
	}
	write(old, false)
	replaced := read(a, "2")
	if err := b.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	write(replaced, false)
	current := read(a, "")
	write(start, false)
	if err := b.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	write(current, false)
	write(read(b, ""), true)
}

func TestRedisNotifications(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := server(t)
	a, b := l2redis.New(client(), "ns"), l2redis.New(client(), "ns")
	messages, err := b.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	key := "k\n/\xff\x00"
	e := shored.L2Entry{Value: []byte("11"), ExpiresAt: time.Now().Add(time.Minute)}
	if err := b.Set(ctx, "self", e); err != nil {
		t.Fatal(err)
	}
	if err := l2redis.New(client(), "elsewhere").Set(ctx, "other", e); err != nil {
		t.Fatal(err)
	}
	if err := a.Set(ctx, key, e); err != nil {
		t.Fatal(err)
	}
	_, version, ok, err := a.GetForLoad(ctx, key)
	if !ok || err != nil {
		t.Fatalf("GetForLoad = %t, %v", ok, err)
	}
	for _, want := range []bool{true, false} {
		if ok, err := a.SetIfVersion(ctx, key, e, version); err != nil || ok != want {
			t.Fatalf("SetIfVersion = %t, %v; want %t", ok, err, want)
		}
	}
	if err := a.Expire(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := b.Get(ctx, key); err != nil || ok {
		t.Fatalf("after Expire = %t, %v", ok, err)
	}
	if err := a.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	for _, action := range []shored.L2Action{shored.L2Set, shored.L2Set, shored.L2Expire, shored.L2Delete} {
		select {
		case n := <-messages:
			if n.Action != action || n.Key != key {
				t.Fatalf("notification %+v, want %s for %q", n, action, key)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no %s notification", action)
		}
	}
	cancel()
	select {
	case n, ok := <-messages:
		if ok {
			t.Fatalf("extra notification %+v", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription still open")
	}
}

type observedStore struct {
	*l2redis.Store
	fetched chan string
}

func (s *observedStore) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	e, version, ok, err := s.Store.GetForLoad(ctx, key)
	select {
	case s.fetched <- key:
	case <-ctx.Done():
	}
	return e, version, ok, err
}

func TestRedisCaches(t *testing.T) {
	ctx := t.Context()
	clients := server(t)
	a := cache[int](t, l2redis.New(clients(), "peers"))
	fallback := shored.WithStaleIfError(time.Minute, 15*time.Second)
	if err := a.Set(ctx, "warm", 1, fallback); err != nil {
		t.Fatal(err)
	}
	store := &observedStore{l2redis.New(clients(), "peers"), make(chan string, 8)}
	b := cache[int](t, store)
	check := func(want int) {
		t.Helper()
		if got, ok, err := b.Get(ctx, "warm"); err != nil || !ok || got != want {
			t.Fatalf("Get = %d, %t, %v; want %d", got, ok, err, want)
		}
	}
	check(1)
	if err := a.Set(ctx, "cold", 3); err != nil {
		t.Fatal(err)
	}
	if err := a.Set(ctx, "warm", 2, fallback); err != nil {
		t.Fatal(err)
	}
	select {
	case key := <-store.fetched:
		if key != "warm" {
			t.Fatalf("unexpected fetch for %q", key)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no refresh before demand")
	}
	check(2)
	offline := errors.New("source offline")
	loader := func(context.Context) (int, error) { return 0, offline }
	waitMiss := func() {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			_, ok, err := b.Get(ctx, "warm")
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("peer invalidation did not arrive")
			}
			time.Sleep(time.Millisecond)
		}
	}
	if err := a.Expire(ctx, "warm"); err != nil {
		t.Fatal(err)
	}
	waitMiss()
	if got, err := b.GetOrLoad(ctx, "warm", loader, fallback); err != nil || got != 2 {
		t.Fatalf("after Expire = %d, %v", got, err)
	}
	check(2)
	if err := a.Delete(ctx, "warm"); err != nil {
		t.Fatal(err)
	}
	waitMiss()
	if _, err := b.GetOrLoad(ctx, "warm", loader, fallback); err != offline {
		t.Fatalf("after Delete = %v, want %v", err, offline)
	}
}

func TestRedisMissedNotification(t *testing.T) {
	ctx := t.Context()
	clients := server(t)
	// Expose the conditional store only. This node cannot receive messages.
	silent := struct{ shored.VersionedL2Store }{l2redis.New(clients(), "offline")}
	a := cache[int](t, silent)
	b := cache[int](t, l2redis.New(clients(), "offline"))
	for _, operation := range []string{"set", "delete", "load"} {
		t.Run(operation, func(t *testing.T) {
			// Mutate after a has read its version, before its loader returns.
			got, err := a.GetOrLoad(ctx, operation, func(context.Context) (int, error) {
				var err error
				switch operation {
				case "set":
					err = b.Set(ctx, operation, 7)
				case "delete":
					err = b.Delete(ctx, operation)
				case "load":
					_, err = b.GetOrLoad(ctx, operation, func(context.Context) (int, error) { return 7, nil })
				}
				return 42, err
			})
			if err != nil || got != 42 {
				t.Fatalf("loader = %d, %v", got, err)
			}
			cold := cache[int](t, l2redis.New(clients(), "offline"))
			for _, node := range []*shored.Cache[int]{a, cold} {
				v, ok, err := node.Get(ctx, operation)
				if err != nil || ok != (operation != "delete") || ok && v != 7 {
					t.Errorf("after %s = %d, %t, %v", operation, v, ok, err)
				}
			}
		})
	}
}

func TestRedisBestEffort(t *testing.T) {
	ctx := t.Context()
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: filepath.Join(t.TempDir(), "closed.sock")})
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	type report struct {
		key string
		err error
	}
	events := make(chan report, 8)
	c := cache[int](t, l2redis.New(client, "unavailable"), shored.WithClock(fakeclock.New(time.Now())),
		shored.WithSyncEvents(), shored.WithEvents(shored.Events{
			L2Error: func(_ context.Context, key string, err error) { events <- report{key, err} },
		}))
	check := func(key, op string) {
		t.Helper()
		select {
		case got := <-events:
			if got.key != key || !errors.Is(got.err, redis.ErrClosed) || !strings.Contains(got.err.Error(), "L2 "+op+":") {
				t.Errorf("error for %q = %v, want %s on %q wrapping redis.ErrClosed", got.key, got.err, op, key)
			}
		case <-time.After(time.Second):
			t.Fatalf("no %s error", op)
		}
	}
	check("", "subscribe")
	if err := c.Set(ctx, "a", 7); err != nil {
		t.Fatal(err)
	}
	check("a", "set")
	if got, ok, err := c.Get(ctx, "a"); err != nil || !ok || got != 7 {
		t.Fatalf("Get = %d, %t, %v", got, ok, err)
	}
	if got, err := c.GetOrLoad(ctx, "b", func(context.Context) (int, error) { return 9, nil }); err != nil || got != 9 {
		t.Fatalf("GetOrLoad = %d, %v", got, err)
	}
	check("b", "get")
	if got, ok, err := c.Get(ctx, "b"); err != nil || !ok || got != 9 {
		t.Fatalf("local load = %d, %t, %v", got, ok, err)
	}
	if err := c.Expire(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	check("b", "expire")
	if err := c.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	check("a", "delete")
	if _, ok, err := c.Get(ctx, "a"); err != nil || ok {
		t.Fatalf("after Delete = %t, %v", ok, err)
	}
	check("a", "get")
}

func TestRedisMalformedEntry(t *testing.T) {
	ctx := t.Context()
	clients := server(t)
	raw := clients()
	store := l2redis.New(clients(), "malformed")
	if _, _, _, err := store.GetForLoad(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	keys, err := raw.Keys(ctx, "*").Result()
	if err != nil || len(keys) != 1 {
		t.Fatalf("expected one isolated record: %q, %v", keys, err)
	}
	for _, data := range []string{"missing-header", "v\n{", "v\nnull", "v\n{\"value\":42}", "v\n{\"expiresAt\":\"2099-01-01T00:00:00Z\"}"} {
		if err := raw.Set(ctx, keys[0], data, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		reports := make(chan error, 2)
		c := cache[int](t, store, shored.WithEvents(shored.Events{L2Error: func(_ context.Context, _ string, err error) { reports <- err }}))
		got, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) { return 9, nil })
		if err != nil || got != 9 {
			t.Fatalf("local result = %d, %v", got, err)
		}
		if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != 9 {
			t.Errorf("local Get = %d, %t, %v", got, ok, err)
		}
		c.Close()
		<-c.Done()
		if len(reports) != 1 || !strings.Contains((<-reports).Error(), "L2 get:") {
			t.Errorf("missing read error for %q", data)
		}
		if got, err := raw.Get(ctx, keys[0]).Result(); err != nil || got != data {
			t.Errorf("replaced %q with %q, %v", data, got, err)
		}
	}
}

type countedReads struct {
	*l2redis.Store
	reads atomic.Int32
}

func (s *countedReads) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	s.reads.Add(1)
	return s.Store.Get(ctx, key)
}

func TestRedisConcurrentGet(t *testing.T) {
	clients := server(t)
	ctx := t.Context()
	writer := l2redis.New(clients(), "shared-get")
	if err := writer.Set(ctx, "k", shored.L2Entry{Value: []byte("42"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	store := &countedReads{Store: l2redis.New(clients(), "shared-get")}
	reader := cache[int](t, store)
	const callers = 1000
	var ready, finished sync.WaitGroup
	start := make(chan struct{})
	ready.Add(callers)
	finished.Add(callers)
	check := func() {
		if v, ok, err := reader.Get(ctx, "k"); err != nil || !ok || v != 42 {
			t.Errorf("Get = %d, %t, %v", v, ok, err)
		}
	}
	for range callers {
		go func() {
			defer finished.Done()
			ready.Done()
			<-start
			check()
		}()
	}
	ready.Wait()
	close(start)
	finished.Wait()
	check()
	if n := store.reads.Load(); n != 1 {
		t.Errorf("%d Redis lookups for %d callers and a local hit, want 1", n, callers)
	}
}

type delayedRedisGet struct {
	*l2redis.Store
	read, release chan struct{}
}

func (s *delayedRedisGet) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	e, ok, err := s.Store.Get(ctx, key)
	select {
	case s.read <- struct{}{}:
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	default:
	}
	return e, ok, err
}

func TestRedisGetOverlapsVersionedLoad(t *testing.T) {
	ctx := t.Context()
	clients := server(t)
	raw := clients()
	store := &delayedRedisGet{l2redis.New(raw, "overlap"), make(chan struct{}, 1), make(chan struct{})}
	c := cache[int](t, store)
	done := make(chan bool, 1)
	go func() {
		_, ok, err := c.Get(ctx, "k")
		done <- !ok && err == nil
	}()
	select {
	case <-store.read:
	case <-time.After(2 * time.Second):
		t.Fatal("ordinary Get did not read Redis")
	}
	if n, err := raw.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Errorf("ordinary Get left %d records: %v", n, err)
	}
	v, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) { return 9, nil }, shored.WithTimeout(2*time.Second))
	close(store.release)
	if err != nil || v != 9 {
		t.Fatalf("GetOrLoad = %d, %v", v, err)
	}
	if !<-done {
		t.Error("original caller lost its miss")
	}
	if e, ok, err := store.Store.Get(ctx, "k"); err != nil || !ok || string(e.Value) != "9" {
		t.Errorf("Redis = %s, %t, %v", e.Value, ok, err)
	}
	if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != 9 {
		t.Errorf("after delayed response = %d, %t, %v", got, ok, err)
	}
}

// Hold a versioned read after Redis has replied. The subscription and
// unrelated demand still use the real adapter.
type heldRedisRefresh struct {
	*observedStore
	release chan struct{}
}

func (s *heldRedisRefresh) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	e, version, ok, err := s.observedStore.GetForLoad(ctx, key)
	if key == "busy" {
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	}
	return e, version, ok, err
}

func TestRedisBackplaneRefreshLimit(t *testing.T) {
	clients := server(t)
	for _, tc := range []struct {
		name  string
		limit int
	}{{"saturated", 1}, {"on-demand", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			writer := l2redis.New(clients(), tc.name)
			store := &heldRedisRefresh{
				observedStore: &observedStore{l2redis.New(clients(), tc.name), make(chan string, 16)},
				release:       make(chan struct{}),
			}
			reader := cache[int](t, store, shored.WithBackplaneRefreshLimit(tc.limit))
			stale := shored.WithStaleIfError(time.Minute, 15*time.Second)
			for _, key := range []string{"busy", "get", "load", "expire", "delete"} {
				if err := reader.Set(ctx, key, 1, stale); err != nil {
					t.Fatal(err)
				}
			}
			update := func(key string) {
				t.Helper()
				if err := writer.Set(ctx, key, shored.L2Entry{Value: []byte("2"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
			}
			expectRead := func(key string) {
				t.Helper()
				select {
				case got := <-store.fetched:
					if got != key {
						t.Fatalf("versioned read of %q, want %q", got, key)
					}
				case <-ctx.Done():
					t.Fatalf("missing versioned read of %q", key)
				}
			}
			if tc.limit == 1 {
				update("busy")
				expectRead("busy")
			}
			update("get")
			update("load")
			if err := writer.Expire(ctx, "expire"); err != nil {
				t.Fatal(err)
			}
			if err := writer.Delete(ctx, "delete"); err != nil {
				t.Fatal(err)
			}
			// The last message fences the earlier notifications on the same
			// subscription. A canceled Get checks L1 without contacting Redis.
			local, stop := context.WithCancel(ctx)
			stop()
			for {
				if _, ok, err := reader.Get(local, "delete"); err != nil {
					t.Fatal(err)
				} else if !ok {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("Delete blocked behind a refresh")
				}
				time.Sleep(time.Millisecond)
			}
			if v, ok, err := reader.Get(ctx, "get"); err != nil || !ok || v != 2 {
				t.Fatalf("Get = %d, %t, %v", v, ok, err)
			}
			offline := errors.New("source offline")
			loader := func(context.Context) (int, error) { return 0, offline }
			if v, err := reader.GetOrLoad(ctx, "load", loader); err != nil || v != 2 {
				t.Fatalf("GetOrLoad = %d, %v", v, err)
			}
			expectRead("load")
			if v, err := reader.GetOrLoad(ctx, "expire", loader, stale); err != nil || v != 1 {
				t.Fatalf("Expire fallback = %d, %v", v, err)
			}
			expectRead("expire")
			if _, err := reader.GetOrLoad(ctx, "delete", loader, stale); err != offline {
				t.Fatalf("Delete retained fallback, error = %v", err)
			}
			expectRead("delete")
			if tc.limit == 1 {
				close(store.release)
				if v, ok, err := reader.Get(ctx, "busy"); err != nil || !ok || v != 2 {
					t.Fatalf("refresh = %d, %t, %v", v, ok, err)
				}
				update("get")
				expectRead("get")
			}
		})
	}
}
