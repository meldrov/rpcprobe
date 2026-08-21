# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-08-21

Initial release.

### Added

- `rpcprobe check`: concurrent one-shot probe of N endpoints with
  reachability, chain id, client version, eth_blockNumber latency
  (p50/p95/max), head and lag vs the highest head of the same chain,
  cross-endpoint block hash consistency (majority vote), a method support
  matrix (eth_getLogs with block-range ladder, eth_feeHistory,
  eth_maxPriorityFeePerGas, eth_getBlockReceipts, eth_call with state
  override, debug_traceCall, trace_block, eth_getProof), archive depth
  classification, batch size ladder, rate-limit burst and a WebSocket
  newHeads subscription probe. Text, Markdown and JSON output; `--max-lag`,
  `--max-p95`, `--require` thresholds mapped to exit codes.
- `rpcprobe watch`: continuous monitoring with a refreshing table,
  `--json-lines` and a hand-rolled Prometheus `/metrics` endpoint.
- `rpcprobe bench`: small open-loop load generator with p50/p95/p99,
  error rate and achieved RPS.
- Dependency-free JSON-RPC client with batch support and error
  classification; `github.com/coder/websocket` is the only external module.
