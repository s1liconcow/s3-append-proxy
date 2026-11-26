# Original evidence

These JSON files are preserved byte-for-byte from the verification run recorded in [verify-local commit ceca4806546bb244c1885b96ff5f6eb762099222](https://github.com/s1liconcow/verify-local/commit/ceca4806546bb244c1885b96ff5f6eb762099222). The originally ignored raw traces are now retained beside the application they verify.

`mutant/` contains the original campaign and its 29-action failure. `minimized.json` contains the six-action reduction and the hash of its source failure. `regression.json` records the correct implementation's execution of that reduced scenario. `correct/` contains the 100-run, 10,000-action healthy campaign and its retained sample trace.

`validation.json` and `summary.json` are the original combined-repository report and stage summary. They also contain the generic Python/JavaScript runs and the old 38-test workspace total. Those historical toolbox results remain attributed to the original combined checkout; the split proxy workspace has 22 tests.

Absolute paths, source hashes, binary hashes, manifest hashes, controller identity, and environment metadata inside these artifacts describe the original execution environment. Their paths have deliberately been retained. Exact replay requires that original identity. Use the current repository's demonstration to regenerate evidence for your checkout, or inspect this archive with the controller's `report` command.

`SHA256SUMS` inventories the retained JSON bytes. See [the verification report](../../../docs/verification.md) and [fresh evidence](../current/).
