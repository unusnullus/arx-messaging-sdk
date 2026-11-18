# ARX messaging test support

Development-only package. Add it to a consumer's `dev_dependencies`, pinned to
the same repository revision as `comm_pipe`.

`package:arx_messaging_test_support/arx_messaging_test_support.dart` exposes
`defineEventStoreContract`, `EventStoreContractHarness`, `ContractClock` and the
contract event registry. A browser or native host supplies its store harness
and runs the same persistence contract as the SDK's SQLite implementation.

The contract is copied unchanged from the frozen `comm_pipe` test helper.
`scripts/verify_source.py` checks that both copies remain identical. This
extraction does not change the application's existing test imports; AM-4191
adapts those imports separately.
