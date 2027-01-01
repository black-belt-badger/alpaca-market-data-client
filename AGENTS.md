# Working on the Alpaca Market Data Client

Follow the [Haskell working agreement v1](.agents/workflow-v1.md).
The [build and test guide](README.md#build-and-test) explains how to test the
Client with the Market Data API and exercise its executable runtimes.

## Human decisions and agent reviews

Marek Dudek is the sole human maintainer. Record his decision, scope and
stopping point on the owning issue. Agents can implement and verify work
within those limits. Return to Marek if the scope, risk or decision owner
changes. Starting or resuming parked work, running hosted CI, merging and
publishing each require his authorization. A green draft PR is a handoff
to Marek when he requests that stopping point. The
[public Market Data API ownership policy](https://github.com/black-belt-badger/alpaca-market-data-api/blob/b41300f1f93e426456b7d29c67c7af8a210d5fa2/AGENTS.md#human-decisions-and-agent-reviews)
records the family approval boundaries.

Independent reviews give Marek technical evidence for his decision. Link the
owning issue in the PR and record the base, head, API dependency revision,
reviewer and role, verdict, commands, findings and remaining gaps. When
separate contract and failure reviews are required, use different reviewers
on the same revisions. For runtime claims, identify the Client archive,
the runtime tested and the behavior observed. Recheck affected evidence
when the candidate or its inputs change.

There are currently no delegated approvals. To delegate, Marek records a
dated decision on the owning issue naming the person, role, projects,
decisions granted, limits and decisions reserved to him. Link that decision
here. Record changes and withdrawals here and on the issue.

## Haskell conventions

Use two spaces, explicit library export lists and explicit top-level signatures.
Keep types on record fields. Document public values, constructors, selectors and
unusual instances at their definitions, including those exposed through a
facade. Give non-obvious operations a short example using public imports.

Keep pure request and response contracts in the API, transport in the Client
and terminal output in the Demo. Validate input, retain typed failures and
keep credentials and continuation tokens out of diagnostics. Describe defaults,
units, precision, feed restrictions, pagination, cancellation and callback
ordering where they affect the caller.

Use the locked build in the README with `-Wmissing-signatures -Werror`.
Compare the generated Haddock and Hoogle output with the previous revision.
Compile examples as a downstream application and check re-exports against the
API source. A module coverage percentage can miss undocumented fields.
