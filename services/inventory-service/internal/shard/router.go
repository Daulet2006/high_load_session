// Package shard routes a SKU to the PostgreSQL shard that owns it.
//
// Partitioning scheme: hash partitioning with virtual buckets.
//
//	sku --FNV-1a--> hash --% 16--> bucket --bucket map--> shard
//
// Hashing spreads hot and cold SKUs evenly (no hot spot like range
// partitioning by name would create). The extra level of 16 fixed buckets
// makes re-sharding cheap: adding a shard means moving whole buckets (and
// changing the map), not re-hashing every key as plain `hash % N` would.
//
// Trade-off: a query by anything other than the SKU (e.g. "all products of
// category X") must ask every shard and merge the results (scatter/gather).
package shard

import (
	"hash/fnv"
	"slices"
)

// Buckets is the number of virtual buckets; fixed for the life of the system.
const Buckets = 16

// Router maps buckets to shards.
type Router struct {
	shards        int
	bucketToShard [Buckets]int
}

// NewRouter spreads the buckets over n shards in contiguous ranges:
// with 2 shards, buckets 0-7 -> shard 0 and 8-15 -> shard 1.
func NewRouter(n int) *Router {
	r := &Router{shards: n}
	for b := 0; b < Buckets; b++ {
		r.bucketToShard[b] = b * n / Buckets
	}
	return r
}

// Shards returns the number of shards.
func (r *Router) Shards() int { return r.shards }

// Bucket returns the virtual bucket of a sku.
func Bucket(sku string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sku))
	return int(h.Sum32() % Buckets)
}

// ShardOf returns the shard index that owns sku.
func (r *Router) ShardOf(sku string) int { return r.bucketToShard[Bucket(sku)] }

// BucketMap returns bucket -> shard, for the admin endpoint.
func (r *Router) BucketMap() []int { return r.bucketToShard[:] }

// Group splits skus by shard. Shards are returned in ascending order and the
// skus inside a group are sorted. Always taking locks in the same global order
// (shard, then sku) prevents deadlocks between concurrent orders.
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

// GroupOf is the part of a request that one shard handles.
type GroupOf[T any] struct {
	Shard int
	Items []T
}
