package api

// GRPC: prices and stock for order-service

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	inventoryv1 "omnistock/inventory-service/internal/gen/omnistock/inventory/v1"
	"omnistock/inventory-service/internal/service"
)

type GRPC struct {
	inventoryv1.UnimplementedInventoryServiceServer
	svc *service.Service
}

func NewGRPC(svc *service.Service) *GRPC { return &GRPC{svc: svc} }

func (g *GRPC) GetProducts(ctx context.Context, req *inventoryv1.GetProductsRequest) (*inventoryv1.GetProductsResponse, error) {
	if len(req.Skus) == 0 || len(req.Skus) > 100 {
		return nil, status.Error(codes.InvalidArgument, "1..100 skus required")
	}
	ps, err := g.svc.GetProducts(ctx, req.Skus)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	resp := &inventoryv1.GetProductsResponse{}
	for _, p := range ps {
		resp.Products = append(resp.Products, &inventoryv1.ProductAvailability{
			Sku: p.SKU, Name: p.Name, PriceKzt: p.PriceKZT, Available: p.Stock.Available, Shard: int32(p.Shard),
		})
	}
	return resp, nil
}
