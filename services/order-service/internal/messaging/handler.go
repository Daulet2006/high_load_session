// Package messaging decodes saga events from Kafka.
package messaging

// KAFKA: handles inventory.events and payment.events

import (
	"context"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	"omnistock/order-service/internal/events"
	eventsv1 "omnistock/order-service/internal/gen/omnistock/events/v1"
	"omnistock/order-service/internal/kafkax"
	"omnistock/order-service/internal/saga"
	"omnistock/order-service/internal/service"
)

// Applies inventory and payment events as saga steps; nil commits the offset.
func Handler(svc *service.Service) kafkax.Handler {
	return func(ctx context.Context, m kafka.Message) error {
		var in service.Incoming
		switch m.Topic {
		case events.TopicInventoryEvents:
			var ev eventsv1.InventoryEvent
			if err := proto.Unmarshal(m.Value, &ev); err != nil {
				return kafkax.Poison(err)
			}
			in = service.Incoming{EventID: ev.GetMeta().GetEventId(), OrderID: ev.OrderId}
			switch p := ev.Payload.(type) {
			case *eventsv1.InventoryEvent_Reserved:
				in.Event = saga.EvStockReserved
			case *eventsv1.InventoryEvent_ReservationFailed:
				in.Event, in.Detail = saga.EvReservationFailed, p.ReservationFailed.Reason+" "+p.ReservationFailed.Sku
			case *eventsv1.InventoryEvent_Expired:
				in.Event, in.Detail = saga.EvReservationExpired, p.Expired.Sku
			case *eventsv1.InventoryEvent_CommitFailed:
				in.Event, in.Detail = saga.EvCommitFailed, p.CommitFailed.Reason+" "+p.CommitFailed.Sku
			default:
				return nil // newer event kind: ignore
			}
		case events.TopicPaymentEvents:
			var ev eventsv1.PaymentEvent
			if err := proto.Unmarshal(m.Value, &ev); err != nil {
				return kafkax.Poison(err)
			}
			in = service.Incoming{EventID: ev.GetMeta().GetEventId(), OrderID: ev.OrderId}
			switch p := ev.Payload.(type) {
			case *eventsv1.PaymentEvent_Succeeded:
				in.Event, in.PaymentID = saga.EvPaymentSucceeded, p.Succeeded.PaymentId
			case *eventsv1.PaymentEvent_Failed:
				in.Event, in.Detail = saga.EvPaymentFailed, p.Failed.Reason
			case *eventsv1.PaymentEvent_Refunded:
				in.Event = saga.EvPaymentRefunded
			default:
				return nil
			}
		default:
			return nil
		}
		if in.EventID == "" || in.OrderID == "" {
			return kafkax.Poison(errMissing)
		}
		in.Topic = m.Topic
		return svc.Apply(ctx, in)
	}
}

type missingErr struct{}

func (missingErr) Error() string { return "event without event_id or order_id" }

var errMissing = missingErr{}
