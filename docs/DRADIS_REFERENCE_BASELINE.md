# DRADIS reference baseline

## Historical context

This file records the DRADIS revision inspected during the initial venue audit.
It explains the origin of the fill-accounting and strict-query regression cases;
current development and operation rules are in [`@AGENTS.md` · polycopy-engine：代理工作指南](../AGENTS.md#polycopy-engine代理工作指南).

## Fixed reference

| Field | Value |
| --- | --- |
| Repository | `https://github.com/mbordash/DRADIS.git` |
| Commit | `b2dfd04f87e2dbaf6eef833d9cfb2ebaaea81437` |
| Commit timestamp | 2026-08-29T10:28:24-04:00 |
| Selection date | 2026-08-30 |
| Purpose | Audit reference only; not a build or runtime dependency |

This revision is selected because it is the exact local reference in which the
blueprint's `Fill.filled` defect was inspected: immediate FAK zero- and
partial-fill handling computed `matched_shares` but returned the requested
quantity instead. The independent adapter must retain requested, accepted, and
filled quantities as separate values and prove the behavior with its own
tests before it can submit any order.

## Using this reference

The commit in `@docs/DRADIS_REFERENCE_BASELINE.md` — “Fixed reference” identifies the historical audit, rather than a dependency to
keep synchronized with upstream. Record later audits with their own revision
and evidence. Use official Polymarket documentation, SDK behavior and relevant
verification evidence when changing the adapter.
