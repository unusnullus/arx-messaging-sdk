# Version and release policy proposal

Keep the five package versions at their baseline 0.1.0 during extraction. The
candidate is identified by a full Git SHA and its source/dependency manifests.
All five packages used by an application must resolve to that same SDK revision.

After publication approval, reviewed releases may add immutable descriptive tags
and changelogs. Consumers still pin the commit and commit their own lockfile.
A changed SDK repository does not automatically upgrade applications.

SDK fixes land in an SDK PR. Application adoption lands in a separate application
PR containing the new pin, lock changes and any required API adaptation. Do not
couple a repository move with a Signal engine upgrade. Public maintainer/release
authority and vulnerability handling remain AM-4193 decisions.
