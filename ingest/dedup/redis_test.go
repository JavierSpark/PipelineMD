package dedup

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) (*Redis, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { c.Close() })
	return New(c, time.Hour, ""), mr
}

func TestReserveIsOnlyFreshOnce(t *testing.T) {
	d, mr := newTestRedis(t)
	ctx := context.Background()

	fresh, err := d.Reserve(ctx, []string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []bool{true, true, true}; !equal(fresh, want) {
		t.Fatalf("first reserve = %v, want %v", fresh, want)
	}
	fresh, err = d.Reserve(ctx, []string{"b", "d", "a"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []bool{false, true, false}; !equal(fresh, want) {
		t.Fatalf("second reserve = %v, want %v", fresh, want)
	}
	if ttl := mr.TTL(DefaultPrefix + "a"); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("ttl = %v, want within an hour", ttl)
	}
}

func TestTTLExpiryForgetsIDs(t *testing.T) {
	d, mr := newTestRedis(t)
	ctx := context.Background()
	if _, err := d.Reserve(ctx, []string{"x"}); err != nil {
		t.Fatal(err)
	}
	mr.FastForward(2 * time.Hour)
	fresh, err := d.Reserve(ctx, []string{"x"})
	if err != nil {
		t.Fatal(err)
	}
	if !fresh[0] {
		t.Fatal("id should be fresh again after the TTL expired")
	}
}

func TestReleaseAllowsRetry(t *testing.T) {
	d, _ := newTestRedis(t)
	ctx := context.Background()
	if _, err := d.Reserve(ctx, []string{"r1", "r2"}); err != nil {
		t.Fatal(err)
	}
	if err := d.Release(ctx, []string{"r1"}); err != nil {
		t.Fatal(err)
	}
	fresh, err := d.Reserve(ctx, []string{"r1", "r2"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []bool{true, false}; !equal(fresh, want) {
		t.Fatalf("after release = %v, want %v", fresh, want)
	}
}

func TestEmptyAndPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer c.Close()
	d := New(c, time.Minute, "custom:")
	ctx := context.Background()
	if fresh, err := d.Reserve(ctx, nil); err != nil || fresh != nil {
		t.Fatalf("empty reserve = %v, %v", fresh, err)
	}
	if err := d.Release(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reserve(ctx, []string{"k"}); err != nil {
		t.Fatal(err)
	}
	if !mr.Exists("custom:k") {
		t.Fatal("custom prefix not applied")
	}
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestErrorsWhenRedisIsDown(t *testing.T) {
	d, mr := newTestRedis(t)
	mr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := d.Reserve(ctx, []string{"a"}); err == nil {
		t.Fatal("expected an error with redis down")
	}
	if err := d.Ping(ctx); err == nil {
		t.Fatal("expected ping to fail with redis down")
	}
}

func equal(a, b []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
