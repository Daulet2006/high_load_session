package main

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventsv1 "omnistock/contracts/gen/omnistock/events/v1"
)

// Old message (without field 7) decoded by new code: default value.
func TestBackwardCompatible(t *testing.T) {
	b, _ := proto.Marshal(&eventsv1.StockChanged{Sku: "A", Version: 3})
	var m eventsv1.StockChanged
	if err := proto.Unmarshal(b, &m); err != nil || m.Warehouse != "" || m.Version != 3 {
		t.Fatalf("got %+v, %v", &m, err)
	}
}

// Newer message (unknown field 99) decoded by current code: no error, field preserved.
func TestForwardCompatible(t *testing.T) {
	b, _ := proto.Marshal(&eventsv1.StockChanged{Sku: "A", Version: 3})
	b = protowire.AppendTag(b, 99, protowire.VarintType)
	b = protowire.AppendVarint(b, 42)
	var m eventsv1.StockChanged
	if err := proto.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m.Sku != "A" || len(m.ProtoReflect().GetUnknown()) == 0 {
		t.Fatal("known fields must decode and the unknown one must be kept")
	}
}

// A new oneof case is seen by old consumers as an empty payload: they skip it.
func TestUnknownOneofCaseIsIgnorable(t *testing.T) {
	b, _ := proto.Marshal(&eventsv1.OrderEvent{OrderId: "o1"})
	b = protowire.AppendTag(b, 50, protowire.BytesType) // a future "OrderShipped = 50"
	b = protowire.AppendBytes(b, []byte{})
	var m eventsv1.OrderEvent
	if err := proto.Unmarshal(b, &m); err != nil || m.Payload != nil || m.OrderId != "o1" {
		t.Fatalf("got %+v, %v", &m, err)
	}
}
