# OmniStock developer commands (GNU make). Windows: winget install ezwinports.make
K6 = docker run --rm -i --network omnistock_default -v "$(CURDIR)/loadtest:/scripts" grafana/k6 run -q

.PHONY: up down ps logs proto proto-lint proto-breaking proto-baseline test vet encbench seed demo race flash

up:            ## build and start everything
	docker compose up -d --build
down:          ## stop and delete all data
	docker compose down -v
ps:
	docker compose ps
logs:          ## follow the event flow
	docker compose logs -f order-service inventory-1 inventory-2 payment-service catalog-service channel-sync-service

proto:         ## regenerate Go code from .proto
	buf lint && buf generate
proto-lint:
	buf lint
proto-breaking: ## fail if the schema change is not backward/forward compatible
	buf breaking --against proto/baseline.binpb
proto-baseline: ## accept the current schema as the new compatibility baseline
	buf build -o proto/baseline.binpb

vet:
	go vet ./...
test:
	go test ./...
encbench:      ## JSON vs Protobuf size/speed + schema evolution demo
	go run ./tools/encbench

seed:
	pwsh ./scripts/seed.ps1
demo:
	pwsh ./scripts/demo.ps1

race:          ## isolation levels under 100 concurrent buyers (MODE=naive|atomic|for_update|serializable)
	$(K6) -e MODE=$(or $(MODE),naive) /scripts/pos-race.js
flash:         ## 1000 buyers, 50 units, through the whole saga
	$(K6) /scripts/flash-sale.js
