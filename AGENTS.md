# SDK candidate conventions

- This is a private/local extraction candidate for AM-4190. Do not publish it,
  change repository visibility or select a first-party license without approval.
- Preserve the frozen runtime behavior, names, formats and engine versions.
  Explain packaging adaptations in `provenance/source-manifest.json`.
- Do not hand-edit generated bindings. Use the pinned generator and review drift.
- Run `scripts/verify_source.py`, `scripts/verify_dependencies.py` and affected
  suites. Report unexecuted platform checks explicitly.
- Keep imports minimal. Analyze new or modified Dart code, including tests.
- Stage explicit file paths; do not stage build outputs, caches or credentials.
- Use synthetic local data. Never use production keys or mutate host apps.
