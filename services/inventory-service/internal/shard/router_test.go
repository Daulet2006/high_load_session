package shard

import (
	"fmt"
	"testing"
)

func TestBucketIsStable(t *testing.T) {
	if Bucket("SKU-1") != Bucket("SKU-1") {
		t.Fatal("hash must be deterministic")
	}
}

func TestBucketsSpreadOverShards(t *testing.T) {
	r := NewRouter(2)
	counts := make([]int, 2)
	for i := 0; i < 10000; i++ {
		counts[r.ShardOf(fmt.Sprintf("SKU-%d", i))]++
	}
	for s, c := range counts {
		if c < 4000 || c > 6000 {
			t.Fatalf("shard %d got %d of 10000 keys: distribution is skewed", s, c)
		}
	}
}

func TestBucketMapContiguous(t *testing.T) {
	r := NewRouter(2)
	m := r.BucketMap()
	if m[0] != 0 || m[7] != 0 || m[8] != 1 || m[15] != 1 {
		t.Fatalf("unexpected bucket map %v", m)
	}
}

func TestGroupSortsShardsAndSkus(t *testing.T) {
	r := NewRouter(2)
	skus := []string{"Z", "A", "M", "B", "Q", "C"}
	groups := Group(r, skus, func(s string) string { return s })
	total := 0
	for i, g := range groups {
		if i > 0 && groups[i-1].Shard >= g.Shard {
			t.Fatal("shards must be ascending")
		}
		for j := 1; j < len(g.Items); j++ {
			if g.Items[j-1] > g.Items[j] {
				t.Fatal("skus must be sorted inside a shard")
			}
		}
		for _, s := range g.Items {
			if r.ShardOf(s) != g.Shard {
				t.Fatalf("%s placed in wrong shard", s)
			}
		}
		total += len(g.Items)
	}
	if total != len(skus) {
		t.Fatal("items lost")
	}
}
