# Notice preparation

First-party code was extracted from ARX at the revision in provenance/. Ownership
and public license selection require rights-holder approval; this draft grants no
license. Preserve existing source attribution.

The exact Dart dependency identities are in provenance/dependency-baseline.json;
native and browser Cargo.lock files identify upstream crate sources. The native
Signal version is 0.74.1; the compatibility project at 0.106.2 is not the runtime.
The Signal curve25519 patch remains pinned in the Cargo manifests and locks.

`provenance/third-party-inventory.json` records the resolved package/crate sources,
declared Rust licenses and hashes of available license/notice files retained in
`third_party/licenses/`. Missing license texts are explicit review gaps; this is
not a complete approved NOTICE for public distribution.

Before release, verify the complete runtime/build/dev/platform license inventory,
nested notices and selected alternatives against the actual release artifacts.
See docs/publication.md for the host, browser and Swift source-closure decisions.
