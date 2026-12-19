// Package catalog is the MongoDB read model: one search document per product.
package catalog

// DB: MongoDB collection of products

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	eventsv1 "omnistock/catalog-service/internal/gen/omnistock/events/v1"
)

type Catalog struct {
	client *mongo.Client
	coll   *mongo.Collection
	rp     *readpref.ReadPref
}

// Open uses majority write/read concern; reads follow readPref (a secondary may lag).
func Open(ctx context.Context, uri, db, readPref string) (*Catalog, error) {
	mode, err := readpref.ModeFromString(readPref)
	if err != nil {
		return nil, err
	}
	rp, err := readpref.New(mode)
	if err != nil {
		return nil, err
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetServerSelectionTimeout(5 * time.Second).SetRetryWrites(true).SetRetryReads(true))
	if err != nil {
		return nil, err
	}
	coll := client.Database(db).Collection("products", options.Collection().
		SetWriteConcern(writeconcern.Majority()).
		SetReadConcern(readconcern.Majority()).
		SetReadPreference(rp))
	c := &Catalog{client: client, coll: coll, rp: rp}
	for i := 0; i < 60; i++ { // the replica set may still be electing its first primary
		if err = c.ensureIndexes(ctx); err == nil {
			return c, nil
		}
		slog.Warn("mongo not ready, retrying", "err", err)
		time.Sleep(2 * time.Second)
	}
	return nil, err
}

func (c *Catalog) Close(ctx context.Context) { _ = c.client.Disconnect(ctx) }

func (c *Catalog) ensureIndexes(ctx context.Context) error {
	_, err := c.coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		// full-text search on name and category
		{Keys: bson.D{{Key: "name", Value: "text"}, {Key: "category", Value: "text"}},
			Options: options.Index().SetName("text_search").SetWeights(bson.D{{Key: "name", Value: 3}, {Key: "category", Value: 1}})},
		// compound index: filter by category, sort/range by price
		{Keys: bson.D{{Key: "category", Value: 1}, {Key: "priceKzt", Value: 1}}, Options: options.Index().SetName("category_price")},
		// wildcard index: any attribute (attributes.color, attributes.size, ...) is indexed
		{Keys: bson.D{{Key: "attributes.$**", Value: 1}}, Options: options.Index().SetName("attributes_wildcard")},
		{Keys: bson.D{{Key: "inStock", Value: 1}, {Key: "priceKzt", Value: 1}}, Options: options.Index().SetName("instock_price")},
	})
	return err
}

// ApplyProduct upserts by version; stale or duplicate events hit a duplicate-key error and are skipped.
func (c *Catalog) ApplyProduct(ctx context.Context, ev *eventsv1.ProductUpserted) error {
	attrs := bson.M{}
	for k, v := range ev.Attributes {
		attrs[k] = v
	}
	return c.versionedUpsert(ctx, ev.Sku, "productVersion", ev.Version, bson.M{
		"sku": ev.Sku, "name": ev.Name, "category": ev.Category, "priceKzt": ev.PriceKzt,
		"attributes": attrs, "productVersion": ev.Version, "updatedAt": time.Now().UTC(),
	})
}

func (c *Catalog) ApplyStock(ctx context.Context, ev *eventsv1.StockChanged) error {
	return c.versionedUpsert(ctx, ev.Sku, "stock.version", ev.Version, bson.M{
		"sku": ev.Sku,
		"stock": bson.M{"available": ev.Available, "reserved": ev.Reserved, "sold": ev.Sold,
			"version": ev.Version, "warehouse": ev.Warehouse},
		"inStock":   ev.Available > 0,
		"updatedAt": time.Now().UTC(),
	})
}

func (c *Catalog) versionedUpsert(ctx context.Context, sku, versionField string, version int64, set bson.M) error {
	filter := bson.M{"_id": sku, "$or": bson.A{
		bson.M{versionField: bson.M{"$lt": version}},
		bson.M{versionField: bson.M{"$exists": false}},
	}}
	res, err := c.coll.UpdateOne(ctx, filter, bson.M{"$set": set}, options.UpdateOne().SetUpsert(true))
	if mongo.IsDuplicateKeyError(err) {
		slog.Info("stale or duplicate event ignored", "sku", sku, "field", versionField, "version", version)
		return nil
	}
	if err != nil {
		return err
	}
	slog.Info("[PROJECTED]", "sku", sku, "field", versionField, "version", version,
		"matched", res.MatchedCount, "upserted", res.UpsertedCount)
	return nil
}

type Query struct {
	Text, Category     string
	MinPrice, MaxPrice int64
	InStock            bool
	Attributes         map[string]string
	Sort               string // price | -price | name
	Limit              int64
}

func (c *Catalog) Search(ctx context.Context, q Query) ([]bson.M, error) {
	filter := bson.M{"name": bson.M{"$exists": true}}
	if q.Text != "" {
		filter["$text"] = bson.M{"$search": q.Text}
	}
	if q.Category != "" {
		filter["category"] = q.Category
	}
	price := bson.M{}
	if q.MinPrice > 0 {
		price["$gte"] = q.MinPrice
	}
	if q.MaxPrice > 0 {
		price["$lte"] = q.MaxPrice
	}
	if len(price) > 0 {
		filter["priceKzt"] = price
	}
	if q.InStock {
		filter["inStock"] = true
	}
	for k, v := range q.Attributes {
		filter["attributes."+k] = v
	}
	opts := options.Find().SetLimit(q.Limit)
	switch q.Sort {
	case "price":
		opts.SetSort(bson.D{{Key: "priceKzt", Value: 1}})
	case "-price":
		opts.SetSort(bson.D{{Key: "priceKzt", Value: -1}})
	default:
		opts.SetSort(bson.D{{Key: "_id", Value: 1}})
	}
	cur, err := c.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var out []bson.M
	err = cur.All(ctx, &out)
	return out, err
}

func (c *Catalog) Get(ctx context.Context, sku string) (bson.M, error) {
	var doc bson.M
	err := c.coll.FindOne(ctx, bson.M{"_id": sku}).Decode(&doc)
	return doc, err
}

// Facets counts categories, brands and price buckets in one $facet query.
func (c *Catalog) Facets(ctx context.Context, category string) (bson.M, error) {
	match := bson.M{"name": bson.M{"$exists": true}}
	if category != "" {
		match["category"] = category
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: match}},
		{{Key: "$facet", Value: bson.M{
			"byCategory": bson.A{
				bson.M{"$group": bson.M{"_id": "$category", "products": bson.M{"$sum": 1},
					"available": bson.M{"$sum": "$stock.available"}, "avgPrice": bson.M{"$avg": "$priceKzt"}}},
				bson.M{"$sort": bson.M{"products": -1}},
			},
			"byBrand": bson.A{
				bson.M{"$match": bson.M{"attributes.brand": bson.M{"$exists": true}}},
				bson.M{"$group": bson.M{"_id": "$attributes.brand", "products": bson.M{"$sum": 1}}},
				bson.M{"$sort": bson.M{"products": -1}},
			},
			"priceBuckets": bson.A{
				bson.M{"$bucket": bson.M{"groupBy": "$priceKzt",
					"boundaries": bson.A{0, 10_000, 50_000, 200_000, 1_000_000},
					"default":    "1M+", "output": bson.M{"products": bson.M{"$sum": 1}}}},
			},
			"stock": bson.A{
				bson.M{"$group": bson.M{"_id": nil, "available": bson.M{"$sum": "$stock.available"},
					"reserved": bson.M{"$sum": "$stock.reserved"}, "sold": bson.M{"$sum": "$stock.sold"},
					"outOfStock": bson.M{"$sum": bson.M{"$cond": bson.A{"$inStock", 0, 1}}}}},
			},
		}}},
	}
	cur, err := c.coll.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	var out []bson.M
	if err := cur.All(ctx, &out); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return bson.M{}, nil
	}
	return out[0], nil
}

// ReplicaSet returns the state of every member (replSetGetStatus).
func (c *Catalog) ReplicaSet(ctx context.Context) (bson.M, error) {
	var st struct {
		Set     string `bson:"set"`
		Term    int64  `bson:"term"`
		Members []struct {
			Name     string    `bson:"name"`
			State    string    `bson:"stateStr"`
			Health   float64   `bson:"health"`
			Optime   time.Time `bson:"optimeDate"`
			Election time.Time `bson:"electionDate,omitempty"`
		} `bson:"members"`
	}
	if err := c.client.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&st); err != nil {
		return nil, err
	}
	members := bson.A{}
	var primaryOptime time.Time
	for _, m := range st.Members {
		if m.State == "PRIMARY" {
			primaryOptime = m.Optime
		}
	}
	for _, m := range st.Members {
		mm := bson.M{"name": m.Name, "state": m.State, "healthy": m.Health == 1, "optime": m.Optime}
		if m.State == "SECONDARY" && !primaryOptime.IsZero() {
			mm["lagSeconds"] = primaryOptime.Sub(m.Optime).Seconds()
		}
		members = append(members, mm)
	}
	return bson.M{"set": st.Set, "electionTerm": st.Term, "members": members,
		"readPreference": c.rp.Mode().String(), "writeConcern": "majority", "readConcern": "majority"}, nil
}

func (c *Catalog) Describe() string { return fmt.Sprintf("products(readPref=%s)", c.rp.Mode()) }
