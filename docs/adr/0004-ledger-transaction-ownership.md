# Ledger transactions are owned by SQLx

## Decision

A ledger operation that requires a write lock before reading its preconditions
uses `pool.begin_with("BEGIN IMMEDIATE")`. A deferred operation can use
`pool.begin()`. The initiating operation owns the transaction through commit.
Helpers that participate in it borrow the transaction or its connection.

A deferred foreign-key failure reproduced a specific hazard in the operator
recovery path. SQLite rejected COMMIT after the intent had been updated.
The pool's next reader saw the tentative status on the same connection.
SQLx tracks an open transaction until commit succeeds and queues rollback on
drop, including when the operation returns early or its future is dropped.

## Alternatives and consequences

Manually pairing BEGIN and ROLLBACK requires every caller to handle cancellation
and failed commits. A new project transaction wrapper would duplicate the
existing SQLx facility. Existing lock modes, the point where the network
boundary is crossed and all transaction-local evidence checks remain part of
each operation's contract. Budget admission deliberately commits its expiry
decision before returning the domain error.

The recovery regression injects a deferred constraint failure and retries using
the same pool. The architecture test scans Rust query calls for literal
transaction-control statements. Dynamic SQL and macro expansion remain outside
that structural check.
