.PHONY: data job test replay verify evaluate edge-cases crash-test up down e2e

data: data/transactions.ndjson
data/transactions.ndjson:
	mkdir -p data && go run ./cmd/txgen -count 500000

job:            ## build the Flink job
	mvn -q -B -f job/pom.xml package

test:           ## unit tests (set TEST_DATABASE_URL to include the Postgres ones)
	go test ./...
	pytest -q

replay: data    ## run the job over the recorded stream, needs FLINK_HOME
	rm -rf data/out
	scripts/replay.sh --input data/transactions.ndjson --output data/out --merchant-window-s 3600 --parallelism 2

verify:         ## compare the job's output with the Python reference
	python3 tools/verify_flink.py

evaluate: data  ## precision and recall against the ground truth
	python3 tools/replay.py && python3 tools/evaluate.py

edge-cases:     ## malformed and borderline records through both implementations
	rm -rf data/edge
	scripts/replay.sh --input testdata/edge_cases.ndjson --output data/edge --parallelism 2
	python3 tools/verify_flink.py --input testdata/edge_cases.ndjson --output data/edge

crash-test: data ## SIGKILL the job three times and check nothing is lost or repeated
	python3 tools/crash_test.py

up:             ## the full stack on http://localhost:8081
	docker compose up -d --build
down:
	docker compose down -v
e2e:
	scripts/e2e.sh
