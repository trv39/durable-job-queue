# Build, race-test, benchmark, and cleanup targets for the durable job queue binaries.
.PHONY: build test bench clean

build:
	mkdir -p bin
	go build -o bin/server ./cmd/server
	go build -o bin/worker ./cmd/worker
	go build -o bin/chaos ./cmd/chaos

test:
	go test -race -count=1 ./...

bench: build
	./bin/chaos -out chaos_report.json

clean:
	rm -rf bin *.db *.db-wal *.db-shm
