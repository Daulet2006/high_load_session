// Command encbench compares JSON and protobuf size, and shows schema evolution.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "omnistock/contracts/gen/omnistock/events/v1"
)

func main() {
	ev := &eventsv1.OrderEvent{
		Meta:    newMeta("order-service"),
		OrderId: "c65e6268-4c51-4286-aa8a-54b6bc1d2620",
		Payload: &eventsv1.OrderEvent_Created{Created: &eventsv1.OrderCreated{
			Channel: eventsv1.Channel_CHANNEL_KASPI, Customer: "aigerim",
			Items: []*eventsv1.OrderItem{
				{Sku: "IPHONE-15", Qty: 1, PriceKzt: 450000},
				{Sku: "AIRPODS-PRO", Qty: 2, PriceKzt: 120000},
				{Sku: "CASE-IP15-BLK", Qty: 1, PriceKzt: 9900},
			},
			TotalKzt: 699900,
		}},
	}

	pb, _ := proto.Marshal(ev)
	js, _ := protojson.Marshal(ev)
	plain, _ := json.Marshal(map[string]any{
		"eventId": ev.Meta.EventId, "occurredAt": ev.Meta.OccurredAt.AsTime(), "producer": "order-service",
		"orderId": ev.OrderId, "channel": "KASPI", "customer": "aigerim", "totalKzt": 699900,
		"items": []map[string]any{{"sku": "IPHONE-15", "qty": 1, "priceKzt": 450000},
			{"sku": "AIRPODS-PRO", "qty": 2, "priceKzt": 120000}, {"sku": "CASE-IP15-BLK", "qty": 1, "priceKzt": 9900}},
	})

	fmt.Println("=== 1. Size of one OrderCreated event ===")
	fmt.Printf("JSON (encoding/json) : %4d bytes\n", len(plain))
	fmt.Printf("JSON (protojson)     : %4d bytes\n", len(js))
	fmt.Printf("Protobuf (binary)    : %4d bytes  (%.0f%% of JSON)\n", len(pb), 100*float64(len(pb))/float64(len(plain)))
	fmt.Println("\nWhy smaller: no field names on the wire, only a tag = (field_number << 3 | wire_type);")
	fmt.Println("integers are varints (450000 -> 3 bytes, 1 -> 1 byte).")
	fmt.Println("\nFirst bytes of the protobuf message:")
	fmt.Println(hex.Dump(pb[:48]))
	explainFirstFields(pb)

	fmt.Println("\n=== 2. Speed (100 000 encode + decode) ===")
	n := 100_000
	t := time.Now()
	for i := 0; i < n; i++ {
		b, _ := proto.Marshal(ev)
		var out eventsv1.OrderEvent
		_ = proto.Unmarshal(b, &out)
	}
	pbTime := time.Since(t)
	t = time.Now()
	for i := 0; i < n; i++ {
		b, _ := json.Marshal(ev)
		var out eventsv1.OrderEvent
		_ = json.Unmarshal(b, &out)
	}
	jsTime := time.Since(t)
	fmt.Printf("protobuf: %v (%v/op)\njson    : %v (%v/op)\n", pbTime, pbTime/time.Duration(n), jsTime, jsTime/time.Duration(n))

	fmt.Println("\n=== 3. Schema evolution ===")
	// Backward compatibility: a message written BEFORE field 7 (warehouse) existed.
	old := &eventsv1.StockChanged{Sku: "IPHONE-15", Available: 9, Version: 4}
	oldBytes, _ := proto.Marshal(old)
	var decodedByNew eventsv1.StockChanged
	_ = proto.Unmarshal(oldBytes, &decodedByNew)
	fmt.Printf("new code reads old message : warehouse=%q (missing field -> default value)\n", decodedByNew.Warehouse)

	// Forward compatibility: a NEWER producer added field 99 that our code does not know.
	newer := protowire.AppendTag(append([]byte(nil), oldBytes...), 99, protowire.BytesType)
	newer = protowire.AppendString(newer, "added-in-v2")
	var decodedByOld eventsv1.StockChanged
	err := proto.Unmarshal(newer, &decodedByOld)
	fmt.Printf("old code reads newer message: err=%v, sku=%s, unknown bytes kept=%d\n",
		err, decodedByOld.Sku, len(decodedByOld.ProtoReflect().GetUnknown()))
	again, _ := proto.Marshal(&decodedByOld)
	fmt.Printf("re-encoded message still carries the unknown field: %v\n", len(again) == len(newer))
	fmt.Println("Rules: never reuse/renumber a tag, never change a type; `make proto-breaking` (buf breaking) enforces it.")
}

func explainFirstFields(b []byte) {
	fmt.Println("Top-level fields:")
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		b = b[n:]
		var size int
		switch typ {
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			size = m
			preview := string(v)
			if !isPrintable(preview) {
				preview = fmt.Sprintf("<%d bytes of nested message>", len(v))
			}
			fmt.Printf("  field %2d, wire type 2 (length-delimited): %s\n", num, preview)
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			size = m
			fmt.Printf("  field %2d, wire type 0 (varint): %d\n", num, v)
		default:
			size = protowire.ConsumeFieldValue(num, typ, b)
			fmt.Printf("  field %2d, wire type %d\n", num, typ)
		}
		b = b[size:]
	}
}

func isPrintable(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return r < 32 || r > 126 }) < 0
}

func newMeta(producer string) *eventsv1.EventMeta {
	return &eventsv1.EventMeta{
		EventId:    uuid.NewString(),
		OccurredAt: timestamppb.New(time.Now().UTC()),
		Producer:   producer,
	}
}
