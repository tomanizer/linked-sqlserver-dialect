# Test the oldest SQLAlchemy and a real permission denial

## Context

The package supports SQLAlchemy 2.0.0 onwards but CI installed only the latest
patch of each line. Linked autoload relies on a private SQLAlchemy hook, so an
untested release can break it. The empty results for denied keys and view
definitions depend on the exact text of a driver error. Offline tests copied
that text and nothing checked it against SQL Server. CI actions were
referenced by tags that can move.

## Decision

Run the offline suite on SQLAlchemy 2.0.0 as well as the latest 2.0 and 2.1.
Add a second linked server to the sandbox whose login can read tables but is
denied key and view metadata. Check the fallbacks through the public
Inspector and Table autoload in the live suite. Pin the actions in every
workflow to commit SHAs. Date the changelog before freezing a release commit.

## Consequences

CI runs two more offline jobs. SQL Server only accepts denials on these views
in master, so the remote fixture creates a user there. The live suite needs a
sandbox initialized with this fixture. The diagnostic is verified for Linux and macOS
clients only. Windows formats chained errors differently and stays untested.
Pinned actions need deliberate updates. The dependency range has no upper
bound, which remains a maintainer decision.
