# Publish from GitHub with approval and require checks on main

## Status

Accepted by the maintainer on 2026-12-25.

## Context

Releases up to 0.4.0 were built and uploaded by hand with a stored PyPI token. Only
recorded hashes linked the public files to the reviewed commit. The checks on `main`
reported results but could not stop a merge.

## Decision

- Publish through `.github/workflows/release.yml`, registered with PyPI as the
  project's trusted publisher and tied to the `pypi` environment. No PyPI token is
  stored in GitHub.
- Start it by pushing a `v*` tag. The build job stops unless the tag matches the
  version and the commit is on `main` with a successful CI run.
- Build once, in a job that cannot publish. The publishing job has no checkout. It
  only downloads those files and uploads them with the default attestations.
- Protect the `pypi` environment: the maintainer must approve each run, administrators
  cannot bypass that, and only `v*` tags can use it. Approval covers the commit and hashes in the run summary.
- Require the CI test and integration jobs and `review-record` on `main` through a
  ruleset with no bypass.

The environment, the ruleset and the PyPI registration are settings outside this
repository's files. Merging this record does not create them.

## Consequences

A merged change cannot publish without a tag and an approval. The approver and the
person who pushes the tag can be the same account, so approval confirms intent and is
not a second opinion. `review-record` still cannot tell who wrote a review.

The tag now exists before the files are approved, and it must not be moved. Rejected
files, or a failure that needs a source change, need a new version. If the build failed
because CI had not finished or a download broke, rerun the same workflow run.

Renaming a CI job or changing its matrix blocks merges until the ruleset names the
new checks. Changing the workflow filename or environment name breaks publishing
until PyPI is updated.

The first release through this workflow is its first full test. Revoke the old PyPI
token only after that succeeds. To go back, remove the trusted publisher and the
workflow, then publish by hand.
