# Versioning and application releases

Pin all SDK packages used by an application to the same full Git commit and commit the application lockfile. SDK updates go through SDK review. The host adopts an update in a separate change that records its new pin, resolved dependencies and any required integration changes.

To identify the SDK used by an application release, read the resolved SDK commit from the lockfile of that release. ARX 4.5.8 builds 838 and 839 both resolved to `f52e4b88ffe5cbf4d79fc44d03ec1a688f6a6071`. This is a historical record for those two builds.
