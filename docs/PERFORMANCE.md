# Performance Notes

Baseline targets:
- Chunk size default: 64 MiB
- HTTP data plane chunk PUT/GET with worker-side LRU cache
- Consistent hashing with 150 virtual nodes

Planned benchmark suites:
- Throughput benchmark (`tests/benchmark/throughput_test.go`)
- Latency benchmark (`tests/benchmark/latency_test.go`)
- Scalability benchmark (`tests/benchmark/scalability_test.go`)
