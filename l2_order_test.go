//go:build go1.25

package shored_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/prodzombie/shored"
)

type blockedWrite struct {
	*memoryStore
	*gate
}

func (s *blockedWrite) Set(ctx context.Context, key string, e shored.L2Entry) error {
	if key == "k" && string(e.Value) == "1" {
		close(s.started)
		<-s.release
	}
	return s.memoryStore.Set(ctx, key, e)
}

func TestL2KeepsMutationOrder(t *testing.T) {
	for _, op := range []string{"set", "delete", "expire", "after load"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				store := &blockedWrite{&memoryStore{}, newGate()}
				c := shored.New[int](shored.WithL2(store))
				first, second := make(chan error, 1), make(chan error, 1)
				go func() {
					if op == "after load" {
						_, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) { return 1, nil })
						first <- err
					} else {
						first <- c.Set(ctx, "k", 1)
					}
				}()
				<-store.started
				go func() {
					switch op {
					case "delete":
						second <- c.Delete(ctx, "k")
					case "expire":
						second <- c.Expire(ctx, "k")
					default:
						second <- c.Set(ctx, "k", 2)
					}
				}()
				synctest.Wait()
				if err := c.Set(ctx, "other", 3); err != nil {
					t.Error(err)
				}
				wantHit := op == "set" || op == "after load"
				check := func(place string, cache *shored.Cache[int]) {
					t.Helper()
					v, ok, err := cache.Get(ctx, "k")
					if err != nil || ok != wantHit || ok && v != 2 {
						t.Errorf("%s after %s: Get = (%d, %t, %v)", place, op, v, ok, err)
					}
				}
				check("local", c)
				close(store.release)
				if err := <-first; err != nil {
					t.Error(err)
				}
				if err := <-second; err != nil {
					t.Error(err)
				}
				check("cold peer", shored.New[int](shored.WithL2(store)))
			})
		})
	}
}
