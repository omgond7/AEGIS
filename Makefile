.PHONY: build build-server build-worker build-cli test test-server test-worker test-cli run stop demo demo-recovery demo-partition demo-fencing chaos benchmark system-test e2e clean

build: build-server build-worker build-cli

build-server:
	cd aegis-server && ./mvnw clean package -DskipTests

build-worker:
	cd aegis-worker && CGO_ENABLED=0 go build -o ../bin/aegis-worker ./cmd/worker

build-cli:
	cd aegis-cli && CGO_ENABLED=0 go build -o ../bin/aegis-cli ./cmd/cli

test: test-server test-worker test-cli

test-server:
	cd aegis-server && ./mvnw test

test-worker:
	cd aegis-worker && go test ./... -v -count=1

test-cli:
	cd aegis-cli && go test ./... -v -count=1

run:
	docker compose up --build -d

stop:
	docker compose down -v

demo:
	./scripts/demo.sh

demo-recovery:
	./scripts/demo_recovery.sh

demo-partition:
	./scripts/demo_partition.sh

demo-fencing:
	./scripts/demo_fencing.sh

chaos:
	./scripts/chaos.sh

benchmark:
	./scripts/benchmark.sh

system-test:
	./scripts/system_test.sh

e2e:
	./scripts/system_test.sh

clean:
	rm -rf bin/ aegis-server/target/
