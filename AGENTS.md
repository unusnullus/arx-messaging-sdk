# Working on the ARX Messaging SDK

Open a task branch from `main` and submit a pull request back to `main`.
Changes to the messaging packages belong here. Applications adopt a reviewed SDK
commit in a separate dependency update.

- Preserve public APIs, on-disk formats and wire compatibility unless the change explicitly calls for a migration.
- Follow the [contribution guide](CONTRIBUTING.md) when changing a file listed in the extraction manifest.
- Regenerate bindings with the pinned generator and review the resulting diff.
- Run `python3 scripts/verify_source.py`, `python3 scripts/verify_dependencies.py` and the affected tests. Analyze changed Dart code, including tests.
- Stage explicit paths. Use synthetic test data and keep credentials, private logs and local caches out of Git.
