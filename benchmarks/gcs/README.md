# GCS benchmark

Storage-only benchmark for MapReduce. Run on a Compute Engine VM in the same region as a dedicated Standard storage bucket.

## Build

```sh
go mod tidy
go test ./...
go build -o gcs .
```

## Run

```sh
mkdir -p results
./gcs -bucket "$BUCKET" -prefix "smoke-$(date +%s)" -mode smoke > results/smoke.csv
./gcs -bucket "$BUCKET" -prefix "objects-$(date +%s)" -mode objects > results/objects.csv
./gcs -bucket "$BUCKET" -prefix "concurrency-$(date +%s)" -mode concurrency > results/concurrency.csv
./gcs -bucket "$BUCKET" -prefix "small-$(date +%s)" -mode workload -scale small > results/small.csv
./gcs -bucket "$BUCKET" -prefix "medium-$(date +%s)" -mode workload -scale medium -repeats 1 > results/medium.csv
```

Run modes separately. Each run must use a unique prefix. Use `-mode finalize` to isolate output finalization. Default timeout is 45 minutes per invocation. Objects and concurrency modes delete their measured objects after each repetition; workload and finalize retain objects for inspection and require cleanup.

CSV reports aggregate application payload throughput and latency per logical operation (per task for workload). SDK retries and HTTP request counts are not measured. Compose transfers no application payload; compare elapsed time, not its zero payload throughput. Staging is reported separately and Shuffle reads and Reduce writes are isolated.

No warm-up is excluded automatically - run a separate smoke or short pilot before starting. For CPU and peak RSS, wrap the executable with `/usr/bin/time -v`. The synthetic payload is generated once and reused; no local dataset files are required.
