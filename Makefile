.PHONY: run test race bench vet fmt tidy demo

run: ## Run the simulation with defaults
	go run ./cmd/sim

demo: ## Short, illustrative run
	go run ./cmd/sim -duration 6s -dist uniform

test: ## Unit + stress tests
	go test ./... -count=1

race: ## Tests under the race detector (validates the concurrent scheduler)
	go test ./... -race -count=1

bench: ## Hot-path benchmarks
	go test ./internal/scheduler -bench=. -benchmem -run=XXX -benchtime=2000000x

vet:
	go vet ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy
