// Package events holds Kafka topic names.
package events

// KAFKA: topic names

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "omnistock/channel-sync-service/internal/gen/omnistock/events/v1"
)

// Key is order_id for order, payment and inventory topics, sku for the others.
const (
	TopicOrderEvents     = "order.events"
	TopicPaymentCommands = "payment.commands"
	TopicPaymentEvents   = "payment.events"
	TopicInventoryEvents = "inventory.events"
	TopicStockChanges    = "stock.changes"
	TopicProductCatalog  = "product.catalog"
	TopicStockSyncDLQ    = "stock.sync.dlq"
)

func NewMeta(producer string) *eventsv1.EventMeta {
	return &eventsv1.EventMeta{
		EventId:    uuid.NewString(),
		OccurredAt: timestamppb.New(time.Now().UTC()),
		Producer:   producer,
	}
}
