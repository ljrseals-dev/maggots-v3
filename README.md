# Maggots

A local job runner for people with one computer or GPU and no cloud budget.

## Try it in five minutes (no PyTorch needed)

```bash
pip install -e .
maggots worker examples/line_fit.py
```

In a second terminal:

```bash
maggots jobs submit fit '{"steps": 2000, "delay": 0.005}'
maggots jobs list              # state and progress; copy the id
maggots jobs logs JOB_ID
maggots jobs cancel JOB_ID     # while it is still running
```

In Windows PowerShell, check the quoting of the JSON; `maggots jobs submit fit`
with no payload always works.

A handlers file is ordinary Python that runs with your permissions.
Only run files you trust.

Orchestration for models: lazy loading, sequential pipelines, a durable job queue,
hash-verified checkpoints, a training loop and permission-checked agent handlers.
PyTorch is optional for the core and required for tensor work.

```bash
pip install -e ".[torch]"
python -m unittest discover -s tests -v
```

```python
import torch
from maggots import Maggots, Pipeline, PipelineStep

app = Maggots()  # state lives in ~/.maggots
app.models.register("linear", factory=lambda: torch.nn.Linear(2, 1))
pipeline = Pipeline([PipelineStep("score", "linear")])
print(app.run(pipeline, torch.ones(1, 2)).output)

def infer(payload, check):
    out = app.run(pipeline, torch.tensor(payload["x"]), check).output
    return out.tolist()

job = app.jobs.submit("infer", {"x": [[1.0, 2.0]]})
app.worker({"infer": infer}).drain()
print(app.jobs.get(job.id).result)
```

CLI: `maggots doctor`, `maggots distributed`, `maggots worker FILE [--drain]`,
`maggots jobs submit|list|inspect|logs|cancel|retry`.

See [docs/architecture.md](docs/architecture.md) and [docs/security.md](docs/security.md).

## Upgrading from 0.2

The job database is upgraded in place the first time 0.3 opens it.

## Upgrading from 0.1

This is a breaking rewrite.

| 0.1 | 0.2 |
| --- | --- |
| `ModelRegistry` and `LifecycleRegistry` | `ModelRegistry` |
| `Orchestrator(registry).run(...)` | `Maggots(...).run(...)` |
| `JobManager` | `app.jobs` and `app.worker(...)` |
| `CheckpointManager` | `app.checkpoints` |
| `ResourceManager` | `runtime_report()` and `MemoryBudget` |
| `maggots system info`, `devices list` | `maggots doctor` |
| `dispatch(order, permission)` | `dispatch(order)`; permission is the task type |

Old job databases and checkpoint indexes are not read. Keep 0.1 for existing data.
