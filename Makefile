# OmniStock developer commands (GNU make). Windows: winget install ezwinports.make
K6 = docker run --rm -i --network omnistock_default -v "$(CURDIR)/scripts/loadtest:/scripts" grafana/k6 run -q

# Every service and contracts/ is its own Go module.
WITH_EVENTS = catalog-service channel-sync-service console inventory-service order-service payment-service
WITH_GRPC   = inventory-service order-service
MODULES     = contracts services/marketplace-mock $(WITH_EVENTS:%=services/%)

.PHONY: up down ps logs proto proto-lint proto-breaking proto-baseline test vet encbench seed demo race flash $(WITH_EVENTS:%=proto-%) $(MODULES:%=test-%) $(MODULES:%=vet-%)

up:            ## build and start everything
	docker compose up -d --build
down:          ## stop and delete all data
	docker compose down -v
ps:
	docker compose ps
logs:          ## follow the event flow
	docker compose logs -f order-service inventory-1 inventory-2 payment-service catalog-service channel-sync-service

proto: proto-lint $(WITH_EVENTS:%=proto-%) ## regenerate Go code from .proto into every service
	cd contracts && buf generate --path proto/omnistock/events
$(WITH_EVENTS:%=proto-%): proto-%:
	cd contracts && buf generate --path proto/omnistock/events $(if $(filter $*,$(WITH_GRPC)),--path proto/omnistock/inventory) -o ../services/$*/internal
proto-lint:
	cd contracts && buf lint
proto-breaking: ## fail if the schema change is not backward/forward compatible
	cd contracts && buf breaking --against proto/baseline.binpb
proto-baseline: ## accept the current schema as the new compatibility baseline
	cd contracts && buf build -o proto/baseline.binpb

vet: $(MODULES:%=vet-%)
$(MODULES:%=vet-%): vet-%:
	go -C $* vet ./...
test: $(MODULES:%=test-%)
$(MODULES:%=test-%): test-%:
	go -C $* test ./...
encbench:      ## JSON vs Protobuf size/speed + schema evolution demo
	go -C contracts run ./encbench

seed:
	pwsh ./scripts/seed.ps1
demo:
	pwsh ./scripts/demo.ps1

race:          ## isolation levels under 100 concurrent buyers (MODE=naive|atomic|for_update|serializable)
	$(K6) -e MODE=$(or $(MODE),naive) /scripts/pos-race.js
flash:         ## 1000 buyers, 50 units, through the whole saga
	$(K6) /scripts/flash-sale.js
