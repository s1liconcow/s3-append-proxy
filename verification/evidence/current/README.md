# Current split-repository evidence

These artifacts were generated after moving the application into `s3-append-proxy`. They retain the new declared workspace, source, dependency lock, manifest, adapter binary, controller binary, and environment identities.

`summary.json` records all demonstration stage outcomes. `install.json` records the first actual installation from the pinned Git revision; the summary records its successful cached recheck. `mutant/` contains the discovered failure, `minimized.json` its valid reduction, `regression.json` the correct implementation's execution, and `correct/` the fresh 100-run campaign with a retained clean sample. `http-demo.json` records the actual HTTP demonstration.

Use `report` to inspect these artifacts. Exact replay requires the recorded execution identity; a different checkout path or rebuilt binary may require regenerating local evidence with `python3 scripts/demo.py`. Preserve recorded identities when archiving.

`SHA256SUMS` inventories the retained JSON bytes. See [the verification report](../../../docs/verification.md).
