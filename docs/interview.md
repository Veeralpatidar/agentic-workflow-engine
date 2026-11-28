# Interview preparation

## Project introduction (adapt after studying the code)

This project explores async dag workflow executor with sqlite checkpoints, retries and approval gates. Task records specify dependencies, retry limits, timeout and approval. Workflow uses Kahn topological sorting to reject cycles. Executor launches ready coroutines up to a worker limit and saves successful JSON outputs to Store. A fingerprint rejects reuse of a run ID with different inputs, graph or declared tool version. On re-run, saved tasks are reused. The benchmark compares local configurations under a documented workload. I would not generalize those results to production traffic.

## Questions and answers

**What is a DAG?**

A directed graph without cycles, so dependency order can be determined.

**Why asyncio?**

Independent I/O tasks can wait concurrently without blocking the entire workflow.

**What happens after failure?**

Retry with bounded backoff; exhausted tasks fail and dependent tasks are blocked.

**What is checkpointing?**

Persist successful outputs and reuse them on a matching run.

**Is execution exactly once?**

No. Use idempotent tools and transactional external operations to reduce duplicated effects.

## Learn and explain

DAG validation is O(V+E), with O(V+E) adjacency storage. This executor rescans the topological order as tasks finish, so worst-case scheduling overhead can be O(V(V+E)); the worker cap bounds active coroutines. SQLite stores successful outputs.

Single-process scheduler; use one executor per run ID. Tools must be idempotent because a crash after an external effect but before checkpoint commit can cause re-execution. Approval is a local CLI flag, not identity-based authorization. Default agents are deterministic text tools. Optional Ollama summarizer is not tested; no external tools are automatically executed by generated text. Timeout on a thread does not kill the underlying request. Synthetic sleep benchmark measures scheduling, not LLM latency.
