# Application regression with one Rust state owner

This page records M12-02. The [final checks](rollout-review.md#final-checks)
repeat the full suite with the installed application on both selections
and include the additional diagnostics from the performance review.

## Revised pair

Keep the [original freeze](../benches/candidate.md) for the first attempts.
After correcting the failures below, repeat the campaign with
`0.1.1.dev291+rf870fcc11724` and [these 14 SHA-256 values](../benches/revised.sha256).
The original application, four original Summary wheels, four candidate Summary
wheels and exported runtime dependencies are unchanged. Rebuild the candidate
application and all four Core wheels. No configuration, timeout, coverage
floor or performance cutoff changed.

The revision label identifies the product patch within M12-02. Verify from
the checkout root with the M12-02 commit in `REV`.

```sh
git diff --binary --full-index --no-renames 29b2f5300ba5 "$REV" -- src/takler native/crates native/summary | sha256sum
```

Expected SHA-256 is `f870fcc117247d840c39fc3fa4e8167e656d9499855289bde45d19b65c9ae149`.
The application wheel used `SETUPTOOLS_SCM_PRETEND_VERSION_FOR_TAKLER=0.1.1.dev291+rf870fcc11724`
with `uv build --offline --wheel`. All 126 Python modules other than the generated
version file matched the checkout byte for byte. Core used the locked release
build from the [release script](../tools/release/build.sh). Preserve the actual
wheels for the rest of the review. Rebuilt wheels can differ in metadata.

The CPython 3.14.3 application tests use the checkout and installed Core and
Summary. Independent wheel runs use `m12-host` or `m12-suite-final` with the
application imported from `lib/python3.14/site-packages/takler/__init__.py`.
The installed extensions and service interface are checked as described in
the [launch protocol](../benches/candidate.md#scenario-environment).
Private files stay under the evidence directory outside the checkout.

## Findings from the first attempts

The exploratory Rust run of `pytest tests` had 4,292 passes, 22 failures
and 14 skips. During diagnosis some subprocesses and source checks picked up
in-progress host edits. The rerun uses fixed application sources. Keep all
of these findings in the record.

- The mixed-load verifier compared exact fixed records on restore. Of 1,002
  nodes, 750 plain tasks differed only in public JSON key order. Match Python
  insertion order including in-limit attributes. Keep byte-level comparisons.
- Three fixtures transferred an offline collection by iterating
  `bunch.flows.values()`. The live registry can now take the original objects
  after validation. An unsuccessful transfer preserves the source. A running
  Python or Rust scheduler retains exclusive ownership.
- Local status-only edits can precede holder reconciliation. Import the
  explicit table without inventing claims. Missing or undercounted task
  reservations block admission until reconciled. Recovery still audits both
  directions, attempt ownership and totals. The generated rejection tests
  also passed with five independent seeds.
- A synchronous logging hook can reject a forced retry after its submission.
  Restore the earlier in-flight identity only for the matching current ticket.
  Preserve unrelated writes, inline reports and newer attempts. A completed
  first submission retains its identity and capacity after a logging failure.
- Local display names containing a colon are readable in summary pages.
  DefinitionDocument v1 still rejects them. This diagnostic input is outside
  the portable checkpoint definition format.
- One changed-query waiter completed out of FIFO order. Release the slot when
  the caller receives the result. On timeout or cancellation the worker is
  still charged until completion. Fifty repetitions per backend passed with
  a cancelled waiter and a second change during queueing.
- Four Go assertions were denied after an in-process benchmark role had left
  `USER` and `LOGNAME` set to its fixture identity. Restoring both variables
  isolates the test. The standalone rerun passed without changing the operator
  whitelist. An interim bare exception in Bunch was replaced with FlowStateError.

## Behavioral evidence

The installed [same-process example](python/test_same_process.py) and
[preloaded and empty service tests](python/test_entrypoints.py) passed all
seven cases with each backend. They check the original Task reference, PID
and thread at submission, explicit Begin, run-until-complete, both transports,
shared limits, no premature execution and the final save. The application's
default remains Python.

| Check | Result |
| --- | --- |
| Locked Rust tests, fmt and Clippy with warnings denied | 77 scheduler tests, 84 workspace tests including those 77 |
| Separate capture and offline shadow replay | Six traces, all 80 steps matched, zero incomplete. Both standalone replay tests also passed with an empty environment except `PATH=/nonexistent` and no linked Python runtime |
| Fixed reference and generated comparisons | 150 scheduling cases with 752 steps, 150 tree cases with 1,188 steps, 250 interleavings with 3,530 steps and 582 submissions |
| Trigger comparisons | 85 fixed, 256 guard combinations, 1,000 generated with 459 syntax errors, 123 binding errors, 304 evaluation errors and 114 values |
| Explicit installed-wheel native tests | 165 passed including callbacks, shared-state lifetime, preloaded and empty service, checkpoint rejection and restart |
| Rust-selected strict unit coverage | 3,482 passed, one HTTP-only skip. Client/protocol 87%, serialization 91%, schema 99%, flow replacement 93%, auth 91%, zombie 97%, audit 95%, TLS 100%, TUI 62% |
| Paired Go | Uncached `go test -count=1 ./...` and `make check` passed including protocol and wire fixtures. Common 77.5%, cmd 85.0% |
| Scenario infrastructure | 41 catalog entries verified, 199 harness tests passed |

Use `-B -m pytest -q -rfEs --tb=short tests` with the paired Go checkout
adjacent and the four CLI variables in [the first campaign](application-regression.md).
Set `TAKLER_CLIENT_BIN` and `ORVIX_BIN` to the actual binaries. Supply the direct
takflow source on `PYTHONPATH`. Repeat once with `TAKLER_CORE_BACKEND=rust`
and once with the variable absent. Run `native/tests/python` explicitly
and use the CI include lists with a separate unit coverage file. These
campaigns overlap, so their counts cannot be added.

The unset backend passed 4,314 tests with 14 skips. The first full run with
the revised Core passed 4,313 cases with 14 skips. Its memory-only
`missing_final` fault injection hit the external 27 s deadline during
concurrent testing. The parent terminated its own child at 27.03 s.
An isolated repeat of the entire Rust run passed 4,314 tests with the same
14 skips in 608.42 s. The same fault injection took 18.34 s and exited
successfully. The timeout and assertion were unchanged. The exact cause
of the earlier timeout is unresolved. Skips include the separate G0
validation runner, an empty scope parameter set and an HTTP-only content
type check. No G0 validation result is claimed.

## Scenario attempts

The first release passed 36 of 37 non-capacity cases and seven of eight
Go/HTTP pairings. Both QRY-002 runs failed on the first changed subscription,
at 12.31 and 12.22 seconds respectively. A separate diagnostic reproduced
the failure. The first clock tick marked the subscribed Flow's generated
DATE and TIME as a parameter edit, which required a structural reset.
Classify clock values as runtime fields and retain the invalidation of actual
user parameter edits. A regression crosses a minute boundary while changing
one task in the subscribed Flow.

The [M5 failure](application-regression.md#other-repositories) happened later
during expiry of a 120 s old page. The first failure remains unexplained.
The diagnostic retry and subsequent unmodified retry passed. Keep that
history separate from the M12 structural resets.

The revised installation passed all 37 non-capacity cases (five offline and
32 local Python/gRPC) and all eight Go/HTTP pairings (EXE-001, DPL-003,
DEP-001, QRY-001, QRY-002, QRY-003, SEC-003 and RCV-001). QRY-002 completed
in 126.90 s and 124.42 s respectively, including the expiry and reconnect
checks. Every result file reported success. The 38 and nine service logs
respectively confirmed the revised application, installed extensions, API 3
and `takler_core_native.LiveCore` at construction, including restarts.
The runner and artifacts were separate from the original campaign.
