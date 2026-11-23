# Publication preparation — not clearance

This private candidate records the publication owner’s choice of AGPL-3.0-only
for first-party SDK code. The SDK license and third-party notices are in
[LICENSE](../LICENSE) and [NOTICE](../NOTICE).
The upstream native libsignal dependencies declare AGPL-3.0-only and the retained
Dart Signal dependency carries GPLv3 text. This inventory is not legal approval.

Before public visibility, AM-4193 must approve the exact file list, all retained
fixtures and history, full third-party notices,
required source/build scope, maintainer and private vulnerability contact.
Do not claim that publishing a facade alone satisfies every obligation.

| Source outside the five packages | Candidate treatment / decision still required |
| --- | --- |
| ARX production DI, registry and encryption classification | Document the composition and approve source/schema distribution; never substitute example event types for the application catalogue |
| Host message handlers and account paths | Remain in ARX; preserve commit, addressing and account-scope contracts |
| Browser EventStore/Signal stores and startup | Existing production adapters stay in ARX; approve a companion source closure and retain browser parity checks |
| Graphene Kotlin/Dart bridge and background service | Keep original lifecycle ownership; decide companion distribution without moving unrelated application features |
| Swift lightweight messenger, NSE, reply/share consumers | Kept in ARX for this SDK PR. The shipped Runner, push extension and share extension also link Swift LibSignalClient. SDK publication alone does not establish source coverage for the iOS application |
| Call packages and host call adapters | Keep call ownership and media/system code unchanged; final source scope requires review |
| Wallet/auth and platform secure stores | Preserve callbacks and state; review required disclosure boundary with the rights holder |

The candidate file manifest and third-party inventory are the review inputs.
Any scope change must update the candidate pin and rerun affected checks. No
publication workflow or application dependency switch is part of AM-4190.
