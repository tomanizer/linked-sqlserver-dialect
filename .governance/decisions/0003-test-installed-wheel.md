# Run linked integration tests against the installed wheel

## Context

An editable install and the repository test helpers put the source tree on
the import path. The package also registers the dialect at import time.
That combination can hide an omitted module or a missing distribution entry
point.

## Decision

In each SQLAlchemy integration job, build the wheel from the source archive
with the default two-stage build. Install the wheel and check dependencies.
Look up the dialect through the installed distribution and SQLAlchemy before
importing the package directly. Check its installation path, class and version.

Copy only the integration tests into the runner temporary directory and run
them in isolated Python mode outside the checkout. Keep the linked fixture,
credential masking, no-skip requirement, timeout and unconditional teardown.
Keep the offline matrix against source to cover development installs.

## Consequences

Building adds work to the live jobs. Integration tests must remain independent
of source-only fixtures. A package missing its entry point fails before the
database pair starts. A failure can be reverted independently of dialect code.
