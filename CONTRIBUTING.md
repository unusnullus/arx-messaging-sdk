# Contributing to the private candidate

Use a task branch and a reviewed PR. Keep behavioral changes separate from
extraction/packaging work. Do not rename packages, crates, FFI symbols or stored
state. Use synthetic fixtures; never import production accounts or private logs.
Run the checks in docs/building.md and review the complete diff, including tests
and imports. No unused or duplicate imports in new or modified code.

Update provenance only after reviewing a deliberate source change against its
recorded origin. Never regenerate an expected fixture to hide incompatibility.
Changes to cryptography/session/storage contracts require appropriate independent
review. The public maintenance and disclosure owners must be approved at AM-4193.
