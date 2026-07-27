# C4 Level 4 — Code walkthroughs

This level zooms into the important classes and the two transfer paths.

## Files in this directory

| File | Focus |
|---|---|
| [entry-point.md](entry-point.md) | `TransferApplication`, config load, branching |
| [spark-path.md](spark-path.md) | `SourceReader` → `SparkTransferRunner` → validation |
| [distcp-path.md](distcp-path.md) | `DistCpTransferRunner` process + file/byte checks |
| [io-and-publication.md](io-and-publication.md) | `PathLayout`, `HadoopIo`, manifest, commit |

## Suggested reading order inside the code

1. `TransferApplication.scala` — entry and branch
2. `config/TransferConfig.scala` — contract of a transfer
3. `io/HadoopIo.scala` + `PathLayout` — publication contract
4. `core/SparkTransferRunner.scala` — happy path for most jobs
5. `core/SourceReader.scala` + `Validation.scala`
6. `core/DistCpTransferRunner.scala` — physical copy path
7. `core/PlatformCompatibility.scala` — runtime guard
8. `model/TransferModels.scala` — manifest/result shape
9. Tests under `src/test/scala` — confirm expected failures

## Code-level diagram (Spark path)

```mermaid
flowchart TD
  A[TransferApplication.main] --> B[TransferConfig.load]
  B --> C{source.kind}
  C -->|distcp| D[DistCpTransferRunner.run]
  C -->|table/files/delta-cdf| E[SparkSession.getOrCreate]
  E --> F[PlatformCompatibility.validate]
  F --> G[SparkTransferRunner.run]
  G --> H[SourceReader.read]
  H --> I[write staging]
  I --> J[Validation.spark]
  J --> K[writeManifest]
  K --> L{valid?}
  L -->|no| M[throw / optional delete staging]
  L -->|yes| N[publishDirectory rename]
  N --> O[writeCommit]
  O --> P[TransferResult.toJson]
  D --> Q[ProcessBuilder hadoop distcp]
  Q --> R[Validation.distCp]
  R --> K
```

## Next

Start with [entry-point.md](entry-point.md), then Spark or DistCp depending on the source kind you care about.
