// Package messaging turns Kafka messages into service calls.
package messaging

import (
	"context"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/kafkax"
	"omnistock/services/inventory-service/internal/service"
)

// OrderEvents handles the order.events topic (the saga steps that concern stock).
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
			return nil // unknown/new event kind from a newer producer: ignore (forward compatibility)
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
