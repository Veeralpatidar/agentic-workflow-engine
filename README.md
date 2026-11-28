# Agentic AI Workflow Engine

Async DAG workflow executor with SQLite checkpoints, retries and approval gates.

## Architecture

```text
Task definitions → DAG validation → bounded asyncio scheduler → registered tools → SQLite checkpoints → approval gate → report
```

## Run locally (Python 3.11–3.13 recommended)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
python cli.py examples/document.txt
python cli.py examples/document.txt --approve
python benchmark.py
```

Optional local model: run an Ollama server locally with a downloaded model, then use `--model MODEL_NAME` and a new `--run-id`. No dataset download needed.

## Design and results

- [High- and low-level design](docs/design.md)
- [Interview walkthrough](docs/interview.md)
- [Local benchmark output](reports/benchmark.json)
- [Unit test output](reports/tests.txt)
- [Benchmark environment](reports/environment.json)

Benchmark scope: 40 independent simulated I/O tasks (15 ms sleep) plus join, 3 trials; not LLM latency.

## Limitations

Single-process scheduler; use one executor per run ID. Tools must be idempotent because a crash after an external effect but before checkpoint commit can cause re-execution. Approval is a local CLI flag, not identity-based authorization. Default agents are deterministic text tools. Optional Ollama summarizer is not tested; no external tools are automatically executed by generated text. Timeout on a thread does not kill the underlying request. Synthetic sleep benchmark measures scheduling, not LLM latency.

Docker and GitHub Actions configuration are supplied but have not been executed in this environment. Benchmark timings depend on hardware and workload; rerun locally before drawing conclusions. This is an educational reference implementation; understand and modify it before representing it as your own work.
