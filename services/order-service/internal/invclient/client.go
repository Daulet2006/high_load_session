// Package invclient is the gRPC client of inventory-service with timeouts and
// fail-over between instances.
package invclient

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	inventoryv1 "omnistock/gen/omnistock/inventory/v1"
)

// Client calls one of several inventory instances.
type Client struct {
	addrs   []string
	clients []inventoryv1.InventoryServiceClient
	conns   []*grpc.ClientConn
	next    atomic.Uint32
}

// New dials all addresses (lazily: gRPC connects on first use).
func New(addrs []string) (*Client, error) {
	c := &Client{addrs: addrs}
	for _, a := range addrs {
		conn, err := grpc.NewClient(a, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.clients = append(c.clients, inventoryv1.NewInventoryServiceClient(conn))
	}
	return c, nil
}

// Close closes the connections.
func (c *Client) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

// GetProducts asks instances in round-robin order. Each attempt has its own
// short deadline: a hung instance costs at most 1s, then the next is tried.
// Only "transport" failures are retried; a real answer (even an error such
// as InvalidArgument) is returned immediately.
func (c *Client) GetProducts(ctx context.Context, skus []string) ([]*inventoryv1.ProductAvailability, error) {
	start := int(c.next.Add(1))
	var lastErr error
	for i := range c.clients {
		idx := (start + i) % len(c.clients)
		actx, cancel := context.WithTimeout(ctx, time.Second)
		resp, err := c.clients[idx].GetProducts(actx, &inventoryv1.GetProductsRequest{Skus: skus})
		cancel()
		if err == nil {
			return resp.Products, nil
		}
		lastErr = err
		code := status.Code(err)
		if code != codes.Unavailable && code != codes.DeadlineExceeded {
			return nil, err
		}
		slog.Warn("inventory instance failed, trying next", "addr", c.addrs[idx], "err", err)
	}
	return nil, errors.Join(errors.New("all inventory instances failed"), lastErr)
}
