// Package events holds topic names and helpers shared by all services.
package events

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "omnistock/gen/omnistock/events/v1"
)

// Kafka topics. Keys: order_id for order/payment/inventory topics (all events
// of one order land in one partition, in order); sku for stock and product.
const (
	TopicOrderEvents     = "order.events"
	TopicPaymentCommands = "payment.commands"
	TopicPaymentEvents   = "payment.events"
	TopicInventoryEvents = "inventory.events"
	TopicStockChanges    = "stock.changes"
	TopicProductCatalog  = "product.catalog"
	TopicStockSyncDLQ    = "stock.sync.dlq"
)

// NewMeta builds the metadata block of a new event.
func NewMeta(producer string) *eventsv1.EventMeta {
	return &eventsv1.EventMeta{
		EventId:    uuid.NewString(),
		OccurredAt: timestamppb.New(time.Now().UTC()),
		Producer:   producer,
	}
}
