# Contributing to the SDK

Create a branch from `main` and open a pull request targeting `main`. Keep behavioral changes separate from
extraction/packaging work. Do not rename packages, crates, FFI symbols or stored
state. Use synthetic fixtures; never import production accounts or private logs.
Run the checks in docs/building.md and review the complete diff, including tests
and imports. No unused or duplicate imports in new or modified code.

For files listed in `provenance/source-manifest.json`, keep the original ARX
path, revision and `source_sha256`. When you edit an imported file, update
`candidate_sha256` to the SHA-256 of its current bytes and describe the change
in `sdk_change`. Existing `adaptation` notes describe extraction work. SDK-only
files added later follow normal Git review and do not need an extraction entry.
The verifier checks the frozen origin identities and the current SDK files
independently. Review fixture changes against the behavior they exercise.
Changes to cryptography/session/storage contracts require appropriate independent
review. See [SECURITY.md](SECURITY.md) for vulnerability reporting.
