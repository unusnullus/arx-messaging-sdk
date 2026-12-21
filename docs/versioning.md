# Find the SDK source for an ARX build

Open **Settings → About** in an ARX version with source links enabled. The source
link opens the exact SDK commit used by that build.

Published [build verification reports](https://github.com/unusnullus/arx-messaging-sdk/releases)
are grouped by ARX version and build number. Find your distribution in the report.
Its section links to the SDK commit and names the JSON attachment with the comparison
results. Reports cover the components listed for that distribution. For a direct
download you can also compare the file's SHA-256 with the archive digest. App stores
may repackage or re-sign the archive.

For a local check, follow the [verification guide](../VERIFICATION.md).
Use the original application file. GitHub's **Source code** downloads contain
the SDK source tree for the tag. They do not contain the ARX application.
Version 1 reports lack package source digests, so a matching archive still
returns `PARTIAL`.

## For application maintainers

Pin every SDK package to the same full Git commit and commit the application
lockfile. The resolved Git revision in the release lockfile identifies the
source used by that build. Adopt SDK updates through a reviewed change in the
consuming application.

## Earlier revisions

ARX 4.5.8 builds 838 and 839 and ARX 4.5.9 build 843 used
[SDK revision f52e4b88](https://github.com/unusnullus/arx-messaging-sdk/tree/f52e4b88ffe5cbf4d79fc44d03ec1a688f6a6071).
The [current NOTICE](../NOTICE) records the AGPL-3.0-only grant for first-party
SDK code in that commit.
