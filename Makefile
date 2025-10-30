
.PHONY: run-go run-rs fmt

run-go:
	cd services/ingest-gateway-go && go run ./...
	# In other terminals:
	# cd services/rules-engine-go && go run ./...
	# cd services/command-orchestrator-go && go run ./...

run-rs:
	cd services/geo-kernel-rs && cargo run
	# In other terminals:
	# cd services/dcx-worker-rs && cargo run

fmt:
	gofmt -w services/*-go || true
	cargo fmt -p geo-kernel-rs -p dcx-worker-rs || true
