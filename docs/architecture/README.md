# Architecture docs (code explainer + C4)

Teaching-oriented notes for the **ADLS Transfer Application** (`adls-transfer-app`).

Style: background → intuition → mental model → walkthrough → behavior → invariants → self-test.  
Diagrams: [C4 model](https://c4model.com/) (Simon Brown) — Context → Containers → Components → Code.

Existing project docs are left untouched:

- [`../../README.md`](../../README.md) — build, config, and usage
- [`../COMPATIBILITY_PLAN.md`](../COMPATIBILITY_PLAN.md) — CDP / Databricks compatibility contract

## Directory layout

```text
docs/architecture/
├── README.md                          ← you are here
├── explainer/                         Linear code-explainer (sections 1–10)
├── 01-context/                        C4 Level 1 + problem/intuition
├── 02-containers/                     C4 Level 2 deployable units
├── 03-components/                     C4 Level 3 packages and pipeline
├── 04-code/                           C4 Level 4 walkthroughs by path
└── 05-behavior/                       scenarios, invariants, self-test
```

## Reading order

| Order | Path | Purpose |
|---|---|---|
| 0 | [explainer/CODE_EXPLAINER.md](explainer/CODE_EXPLAINER.md) | Full linear code-explainer (start here for teaching) |
| 1 | [01-context/](01-context/README.md) | Why it exists; system context diagram |
| 2 | [02-containers/](02-containers/README.md) | JAR, configs, platforms, ADLS layout |
| 3 | [03-components/](03-components/README.md) | Internal modules and control flow |
| 4 | [04-code/](04-code/README.md) | Entry point, Spark path, DistCp path, I/O |
| 5 | [05-behavior/](05-behavior/README.md) | Runtime scenarios, risks, quiz |

## One-sentence mental model

A scheduler invokes one thin JAR with a properties file; the worker reads a source (Spark table/files/CDF or DistCp), writes to `_staging`, validates, atomically renames to `snapshots`, then writes an immutable commit under `_control` so consumers never read unfinished data.
