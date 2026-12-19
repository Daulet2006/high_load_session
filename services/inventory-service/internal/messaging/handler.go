// Package messaging turns Kafka messages into service calls.
package messaging

// KAFKA: handles order.events

import (
	"context"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	eventsv1 "omnistock/inventory-service/internal/gen/omnistock/events/v1"
	"omnistock/inventory-service/internal/kafkax"
	"omnistock/inventory-service/internal/service"
)

// OrderEvents reserves, commits or releases stock; nil commits the offset.
// Duplicate deliveries are safe: reservation rows record what was done.
func OrderEvents(svc *service.Service) kafkax.Handler {
	return func(ctx context.Context, m kafka.Message) error {
		var ev eventsv1.OrderEvent
		if err := proto.Unmarshal(m.Value, &ev); err != nil {
			return kafkax.Poison(err)
		}
		switch p := ev.Payload.(type) {
		case *eventsv1.OrderEvent_Created:
			return svc.Reserve(ctx, ev.OrderId, items(p.Created.Items))
		case *eventsv1.OrderEvent_Confirmed:
			return svc.Commit(ctx, ev.OrderId, items(p.Confirmed.Items))
		case *eventsv1.OrderEvent_Cancelled:
			return svc.Release(ctx, ev.OrderId, items(p.Cancelled.Items))
		default:
			return nil // unknown kind from a newer producer: ignore
		}
	}
}

func items(in []*eventsv1.OrderItem) []service.Item {
	out := make([]service.Item, len(in))
	for i, it := range in {
		out[i] = service.Item{SKU: it.Sku, Qty: it.Qty}
	}
	return out
}
