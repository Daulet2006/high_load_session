// Package shard maps a SKU to its shard: FNV-1a hash into 16 fixed buckets, then a bucket map.
// Fixed buckets let re-sharding move whole buckets instead of rehashing every key.
package shard

import (
	"hash/fnv"
	"slices"
)

const Buckets = 16

type Router struct {
	shards        int
	bucketToShard [Buckets]int
}

// Spreads buckets over shards in contiguous ranges (2 shards: 0-7, 8-15).
func NewRouter(n int) *Router {
	r := &Router{shards: n}
	for b := 0; b < Buckets; b++ {
		r.bucketToShard[b] = b * n / Buckets
	}
	return r
}

func (r *Router) Shards() int { return r.shards }

func Bucket(sku string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sku))
	return int(h.Sum32() % Buckets)
}

func (r *Router) ShardOf(sku string) int { return r.bucketToShard[Bucket(sku)] }

func (r *Router) BucketMap() []int { return r.bucketToShard[:] }

// Group sorts shards and skus, so locks are always taken in one order (no deadlocks).
func Group[T any](r *Router, items []T, skuOf func(T) string) []GroupOf[T] {
	by := map[int][]T{}
	for _, it := range items {
		s := r.ShardOf(skuOf(it))
		by[s] = append(by[s], it)
	}
	var out []GroupOf[T]
	for s := 0; s < r.shards; s++ {
		if g, ok := by[s]; ok {
			slices.SortFunc(g, func(a, b T) int {
				switch x, y := skuOf(a), skuOf(b); {
				case x < y:
					return -1
				case x > y:
					return 1
				}
				return 0
			})
			out = append(out, GroupOf[T]{Shard: s, Items: g})
		}
	}
	return out
}

type GroupOf[T any] struct {
	Shard int
	Items []T
}
