# High-level and low-level design

## High-level design

Task definitions → DAG validation → bounded asyncio scheduler → registered tools → SQLite checkpoints → approval gate → report

## Low-level design

Task records specify dependencies, retry limits, timeout and approval. Workflow uses Kahn topological sorting to reject cycles. Executor launches ready coroutines up to a worker limit and saves successful JSON outputs to Store. A fingerprint rejects reuse of a run ID with different inputs, graph or declared tool version. On re-run, saved tasks are reused.

## Complexity and trade-offs

DAG validation is O(V+E), with O(V+E) adjacency storage. This executor rescans the topological order as tasks finish, so worst-case scheduling overhead can be O(V(V+E)); the worker cap bounds active coroutines. SQLite stores successful outputs.

## Failure modes and scope

Single-process scheduler; use one executor per run ID. Tools must be idempotent because a crash after an external effect but before checkpoint commit can cause re-execution. Approval is a local CLI flag, not identity-based authorization. Default agents are deterministic text tools. Optional Ollama summarizer is not tested; no external tools are automatically executed by generated text. Timeout on a thread does not kill the underlying request. Synthetic sleep benchmark measures scheduling, not LLM latency.

## Reproducing tests and benchmarks

Run `python -m pytest -q` and `python benchmark.py`. See `reports/` for local output. Memory measurements are Python allocation peaks, not whole-process RSS.
