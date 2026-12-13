# M12 performance follow-up

Keep Python as default. Apply the original [workloads and latency limits](candidate.md)
and [resource gates](acceptance.md). The [original decision](../tests/rollout-review.md)
and the [first joint results](joint.md) remain the historical baseline.
A fast diagnostic cannot replace a successful whole-service run.
Use fresh private directories outside the repository. Keep raw data,
user definitions, credentials, scripts and traces there.

## Isolation of costs

Replayed the first two original CAP-004 100k definitions (19,912 nodes
including the Bunch) using the [revised installed wheels](revised.sha256)
on the same CPython 3.14.3 host. Run [writer.py](writer.py) in a fresh
process per configuration. It calls the real command handlers and uses
local CPython monitoring events on selected functions. The scheduler
does not start jobs. Wakeups are on the absolute 10 ms grid. The
observed variant installs the original [capacity wrapper](observe.py)
on the scheduler class. Each row describes one diagnostic operation in
milliseconds. Nested times overlap.

| Operation | Wall with wrapper | Max lag | Snapshot calls | Snapshot total | Wall without wrapper |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial Load | 1,566.129 | 19.684 | 0 | 0 | 1,567.641 |
| Second Load | 17,617.642 | 17,607.716 | 0 | 0 | 17,533.461 |
| Begin all | 2,362.230 | 1,045.570 | 4 | 1,025.033 | 1,306.462 |
| Suspend marker | 487.770 | 477.849 | 2 | 478.362 | 5.485 |
| Resume marker | 509.045 | 499.108 | 2 | 501.150 | 3.709 |

The second Load spent 646.078 ms constructing the definition, 16,158.173 ms
binding Python expressions and 42.008 ms checking limit references.
Registry preparation took 218.293 ms including 14.375 ms of layout
encoding, activation 69.816 ms and version flush 460.780 ms. Begin
spent 7.299 ms in the two native commands including journal publication,
then 1,317.383 ms projecting rows in slices. Wrapping the scheduler's
unrelated lifecycle method invalidated the native effect check for all
three controls, causing before and after copies of the entire Bunch.
The two-flow plain run took no such copies.

The [CLI diagnostic](child_startup.py) starts a local service with five
submitted in-memory tasks. Each receives Init, Meter and Complete from
three fresh interpreters. It measures the same Typer entry point and
the first and only RPC using gRPC interception. All 15 commands and
the final save succeeded. Baseline times in milliseconds follow.

| Stage | Median | p95 and max |
| --- | ---: | ---: |
| Interpreter through script entry | 11.960 | 17.330 |
| Import gRPC | 43.547 | 50.073 |
| Interceptor and application imports | 256.721 | 269.026 |
| Command setup through first send | 10.641 | 16.003 |
| RPC | 6.397 | 9.034 |
| Response through CLI return | 0.193 | 0.484 |
| Process exit and wait | 59.704 | 70.614 |
| End to end | 388.954 | 406.075 |

Use the real traced console script and Shell jobs for acceptance. A
separate import trace identified an eager import of the whole server
while loading the client, including the scheduler, expression parser,
query schemas and checkpoint code.

```bash
export TAKLER_CORE_BACKEND=rust NO_PROXY=localhost,127.0.0.1
"$PY" -B native/benches/writer.py "$CAP_004_DIR" --flows 2 --observed
"$PY" -B native/benches/writer.py "$CAP_004_DIR" --flows 2
"$PY" -B native/benches/child_startup.py
```

## Control effects

Repeated the observed two-flow diagnostic after narrowing the native
effect check to exclude only the asynchronous scheduler entry point.
The full RUN proof remains unchanged. Overrides of scheduler target
lookup and per-task methods still cause the snapshot fallback.

| Command | Wall ms | Max lag ms | Whole-tree effect copies |
| --- | ---: | ---: | ---: |
| Begin all | 1,288.711 | 13.710 | 0 |
| Suspend marker | 5.599 | 1.975 | 0 |
| Resume marker | 4.243 | 1.468 | 0 |

The second Load still blocked for 17,496.409 ms. The control change
does not address expression import or version assembly. The [native
regressions](../tests/python/test_background_load.py) and scheduler
batch, RUN effect and Begin tests passed 108 cases.

## Fresh child processes

The CLI defers the scheduler, query models, package version and logging
backend. Standard YAML connection settings use a checked projection.
Coercions and unexpected shapes use the canonical model on the same
parsed data. The CLI consumes the typed gRPC child status directly.
The public client still constructs its response DTO. Both use the
same generated request, credentials, attempt validation, channel,
deadline and retry policy. HTTP continues to use the DTOs.

Run the [diagnostic](child_startup.py) with `--config --rounds 6`.
After application imports fell to a median 32.319 ms, the 18 calls
took a median 135.483 ms end to end and a maximum 144.639 ms. RPC
median was 5.482 ms. Delaying query models alone had left the first
two calls at 236 and 225 ms in a separate run without configuration.

A separate contention check sent four calls together against a small
service using the original suite's `assets/monitor_child.py`, the
console script and a private connection file. Each round consisted of
four Init calls, seven groups of four Meter updates and four Complete
calls. An intermediate version had a p95 of 208.926 ms. Deferring
logging reduced the next four p95s to 188.103, 183.160, 183.766 and
181.788 ms. After deferring the query wire schema, three consecutive
rounds recorded p95s of 181.351, 183.221 and 179.676 ms. Each call had
one successful RPC. These are development results without concurrent
checkpoints. Use the full CAP runs for the decision.

The [new regressions](../../tests/unit/client/test_cli_startup.py) compare
all five child receipts including failures, request data, attempt IDs
and metadata. They also check configuration equivalence, rejected inputs
and lazy imports. The wider client, server, protocol, packaging, docs,
server logging and entry point run passed 2,590 tests with one skip.

## Appending built-in definitions

The service now constructs a detached Flow on the bounded Load worker.
Rust validates the new suffix against the current tree before publishing
it. Prior slots, attempts and reservations stay in place. The writer
checks external limit references and the registry offset. Projection
copies the root and the final partial shard, reuses unchanged frozen
rows, and builds a new public version from the same committed state.
Extensions, local root pool slots, unresolved prior claims, conflicting
layouts and older bindings retain the general registration path.

With the release-mode extension, all 11 original definitions in
`writer.py --observed` loaded in 17,242.785 ms of handler time. The
second took 1,509.883 ms. The ten additions ranged from 1,067.644 to
1,786.012 ms. The final tree had 104,728 nodes. The worst lag during
Load was 118.520 ms. Begin took 7,615.837 ms including 7,481.734 ms
in bulk publication, with 91.445 ms peak lag. Suspend and Resume took
8.301 and 4.850 ms and made no full copies. This isolated diagnostic
has no jobs or concurrent saves. Writers can still queue behind Begin.

One regression initially exposed missing cross-flow references on first
access to a Python trigger AST. Absolute references in a native import
now resolve against the attached Bunch. The [regression suite](../tests/python/test_background_load.py)
also checks cancellation, rejected additions, attempts, claims, frozen
rows across shard boundaries and checkpoint restoration. The development
runs passed 425 core and Load tests, 1,422 native, server and serialization
tests with three skips, and 85 Rust tests. Counts overlap.

## Checkpoint completion during Begin

Installed the P04 application and release core with the original Summary
wheel in the isolated suite environment. The first [live sync control](sync_control.py)
used the original observer, 11 Loads and 104,728 nodes. The first periodic
save completed while Begin was publishing rows. Its completion callback
raised `VersionUnavailable("state_changing")` after marking the service
status and trying to flush the open writer. The mark invalidated the
sliced candidate, forcing a synchronous rebuild. The worst wakeup was
6,488.191 ms. This run fails the latency gate and exposes a callback
failure even if all client operations return success.

The service still applies checkpoint failures immediately. During an
open transaction the enclosing writer now flushes the result. A
non-structural change to the Bunch during bulk assembly requires one
fresh root row and metadata at commit. A descendant edit or structural
invalidation still discards the provisional version. The regression
first reproduced the callback exception. Tests cover successful saves,
failure, recovery, cancellation and intervening local edits. The last
two cases can still require synchronous publication of mutated state.

The original harness returned success on the P04 wheels. All 36 CLI
receipts and the independent restore passed. A callback fault is not
part of its success predicate. Keep this development attempt outside
the frozen comparisons. Focused tests ran during the final independent
restore, after the jobs and window checks had finished. The subsequent
isolated checkpoint, transaction and fixed-source regression run passed
224 tests.

## File ownership on Shell launch

The P04 run also had four 193–255 ms stalls starting just after Begin.
Three Init receipts took over 200 ms. Overall CLI p95 was 241.365 ms,
including an RPC p95 of 102.949 ms. Every native submission discarded
the artifact index, so the next conflict check read three path fields
on every task. A requeue regression also reproduced a stale conflict
after a native reset removed the old task's references.

The [new tests](../tests/python/test_native_artifacts.py) distinguish
tasks with actual file references from 600 unrelated waiters. A single
native scan returns positions of possible owners. Python resolves paths,
checks other owners and rechecks symlinks. Clean built-in submissions
reuse the index. Requeue, rollback or a layout change cannot leave a
stale owner. Custom and dirty builders still get a full host walk.
Five of the first six tests failed before the fix. All nine now pass.
The wider run passed 541 tests with three skips. Rust passed 85 tests,
formatting and Clippy with warnings denied.

## Publishing just the affected part of a large tree

Run [writer.py](writer.py) with the original CAP-001 directory and
`--observed --halted --flows 15`. This covers nine Loads, nine single-Flow
Begins and all six replacements on the halted server. It omits reads
and periodic saves. The first pass spent 10,549.309 ms in Begin and
blocked for up to 719.559 ms on a replacement.

Sliced bulk publication can now use the same change traversal as a
synchronous flush. For a narrow Begin the new root shares all unchanged
rows and stable indexes. Replacements rebuild the index from the new
preorder. A collapsed journal still forces a full walk. Each changed
shard is copied once. Cancelling a worker waits for it to release its
fixed field source before the transaction exits. The [regressions](../tests/python/test_bulk_projection.py)
compare every row, secret, byte charge and native state with a full
rebuild. The larger test selection passed 1,444 tests with three skips.

The repeat spent 2,388.940 ms on the nine Begins, peaking at 8.260 ms
of lag. The five larger replacements still blocked for 389.523–443.812 ms
before the first projection slice. These require a separate repair.

## Separating replacement preparation from its final gate

A large built-in replacement can construct and initialize an isolated
Flow on the existing bounded definition worker. The scheduler retains
the writer lock and allows reads of the published version. It prepares
references and the new registry on the writer and yields to the loop
before the gate. The gate checks the old identity, running jobs, limit
claims and registration token before the synchronous swap. Cancellation
during preparation drains the worker. A candidate that needs external
binding on import can still take the synchronous path, as can a custom
builder or command override.

On the same 15-file diagnostic the six replacement peaks fell to
36.978–187.624 ms of lag. End-to-end handler times were 504.352–700.785 ms.
This bounds the observed delay to unrelated loop work on this input.
It does not limit the duration of arbitrary registrations or the wait
for a competing writer. The [new tests](../tests/python/test_replace_preparation.py)
cover rejection, cancellation, intervening submissions and replacement,
suspension, freshness after the last yield and external claims. The focused
replacement run passed 100 tests. The broader Rust-selected regression
run passed 1,460 tests including replacement CLI contracts.

## Reusing the private runtime on append

The first halted CAP-001 repeat at `48b9336e2a5f` passed integrity checks
and all 18 reads. The 19,256 loop samples had p99/max of 8.976/174.147 ms.
Among the 1,637 samples during saves these were 6.334/146.742 ms. Looking
only at building the last size raised p99 to 63.917 ms. Keep this
diagnostic split separate from the two acceptance populations. It
motivated an additional repair.

Replayed all 56 input files on the halted server, without the 15-file
cutoff. An addition invalidated the private Rust pin, then allocated
a new copy of every old definition, path and runtime. The journal now
allows an isolated generated suffix to share the prior slots. The last
partial shard and the index use copy on write. Marking any other change
revokes the optimization, even for the same path. The [Rust tests](../crates/takler-core/tests/versions.rs)
exercise partial, exact and multi-shard boundaries and interleaved edits.
All 87 workspace tests and 46 Python regressions passed, as did rustfmt
and Clippy with warnings denied.

| Diagnostic, ms | Before | After |
| --- | ---: | ---: |
| Total wall time of 50 Loads | 29,169.319 | 25,510.650 |
| Median of the 49 append publication times | 26.468 | 0.862 |
| Last append publication | 61.086 | 1.042 |
| Median worst loop lag per Load | 81.700 | 21.376 |
| Worst loop lag across Loads | 149.842 | 133.371 |

Six individual Loads still exceeded 50 ms of lag on the repeat.
The last public version build took 129.719 ms on the worker.

## Extending the public version

On an isolated append the writer supplies the refreshed Bunch summary and
the labels of the added Flow. The fixed Rust reader checks slot order and
subtree membership. A new public version shares earlier records, with
an independent path index. Retained bytes include the updated metadata,
root and suffix, and the new public charge replaces the previous charge.
This changes neither the memory limit nor the exposed schema. Earlier
API 3 wheels without the additional method still rebuild the projection.

On the same 56-file diagnostic, 50 Loads took 22,548.269 ms in total.
The last version build took 11.284 ms. Its label list excludes the
old Flows. The median of the maximum lags per Load was 20.225 ms and
the worst remained 141.279 ms. Six Loads saw a generation 1 collection
over 50 ms. No process-wide collection setting changed for this repair.

The [boundary tests](../tests/python/test_background_load.py) compare
every public upsert and generation, the private rows, secrets and
retention charges to a fresh build. They also cover a simulated older
reader and rejected slot order. The [core tests](../crates/takler-core/src/version.rs)
check sharing and reject invalid sizes, duplicate paths and invalid
subtrees. The workspace passed 88 Rust tests and the selected Python
serialization and writer suite passed 136 tests. Formatting, Ruff and
Clippy passed.

## Whole-service writer checks during development

These are independent installed development builds with the original
Summary wheel and the original observer. The joint diagnostic predates
the halted-service changes. Use the frozen retests for a decision across
workloads.

### Live jobs and foreground commands

At `2100016e5a93` the [live control](sync_control.py) completed with
104,728 nodes, four Shell jobs and four monitoring windows. All 11 Loads
took 17,853.703 ms combined. Begin took 7,892.044 ms and overlapped a
save. The external Suspend and Resume commands including startup took
up to 197.666 and 200.193 ms. They are different operations from a
scheduled client synchronization.

| Operation, ms | n | Median | p95 | p99 | Max | Save n | Save median | Save p95 | Save p99 | Save max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop lag | 70,653 | 1.247 | 2.203 | 5.788 | 173.205 | 23,161 | 1.198 | 2.141 | 5.383 | 173.205 |
| Child CLI | 36 | 133.831 | 178.433 | 183.851 | 183.851 | 12 | 141.722 | 158.914 | 158.914 | 158.914 |
| Child RPC | 36 | 5.141 | 14.719 | 20.977 | 20.977 | 12 | 5.277 | 8.385 | 8.385 | 8.385 |
| Scheduled first summary | 4 | 961.265 | 1,061.585 | 1,061.585 | 1,061.585 | 4 | 961.265 | 1,061.585 | 1,061.585 | 1,061.585 |
| Marker detail bound | 114 | 2.193 | 3.356 | 3.694 | 3.816 | 57 | 2.193 | 3.177 | 3.304 | 3.304 |
| Scheduled equal revision | 85 | 6.852 | 10.983 | 11.947 | 11.947 | 48 | 6.875 | 10.983 | 11.929 | 11.929 |
| Scheduled sparse | 20 | 8.916 | 14.030 | 15.084 | 15.084 | 12 | 8.555 | 15.084 | 15.084 | 15.084 |

The original [live joint run](joint.md#live-equal-revision-results)
reached 33,357.499 ms of lag and 596.838 ms child p95. The new
diagnostic had 23 publications and 157 planned operations including
one expected denial. All four disconnects recovered. There were no
failures, resets, retries or logged callback faults. The periodic
checkpoint verified all four attempts. Peak owned RSS was 4,462,264,320
bytes over 642 samples, with at most 25 processes. The last of 705
version samples had no surviving predecessor, snapshot, query or full
lease, in-flight capture, waiter or reservation. Shutdown and listener
cleanup passed.

### Halted service with replacements

The CAP-001 diagnostic with runtime `f5ecbeddd9ab` lasted 185.000 s.
All 18 reads completed and passed validation. Eight checkpoints were
published. All 56 input files were applied. The last size used 50 Flows,
101,051 nodes and 100,000 leaves. Three summary calls consumed
11,349,686 bytes apiece and three full streams 77,061,363 apiece.

| Population, ms | n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loop, all | 17,337 | 1.379 | 5.921 | 9.189 | 172.320 |
| Loop, saves | 1,446 | 1.002 | 5.830 | 9.850 | 128.950 |
| Loop, largest build phase | 4,164 | 3.896 | 6.399 | 20.976 | 172.320 |
| Largest summary | 3 | 976.289 | 1,229.710 | 1,229.710 | 1,229.710 |
| Largest summary, saves | 1 | 976.289 | 976.289 | 976.289 | 976.289 |
| Largest full stream | 3 | 7,180.416 | 11,207.852 | 11,207.852 | 11,207.852 |
| Largest full stream, saves | 2 | 8,783.352 | 11,207.852 | 11,207.852 | 11,207.852 |

The original [halted service](service-capacity.md#cap-001-halted-service)
recorded 98 delays over 250 ms during the largest build. There were
none in this repeat. Peak owned RSS was 2,087,542,784 bytes. The last
of 176 samples observed one summary lease and two summary snapshots,
no old roots or full leases and no outstanding captures or reservations.
The process exited normally and released the listener. This workload
has no settling interval, so use the endurance test to check expiry.

## Separating file synchronization from loop delay

Two exploratory wide concurrent reads recorded 1,212.805 and 1,105.054
ms of lag during a real checkpoint. In the second interval the process
used about 27 ms of CPU and the single available loop stack was in
`select`. Both are breaches. The following probes help interpret
them without removing either observation.

A diagnostic added a separate interpreter waking every 10 ms and timed
the actual file and directory fsync calls. Four further wide repeats at
200 ms between edits saw maximum lag of 206.569, 193.184, 176.818 and
186.145 ms. A fifth at 10 ms completed 1,802 edits with 199.037 ms peak
lag. The separate interpreter saw no wakeup over 35 ms in any of these
runs. The first 282,483,599-byte file sync in each took between 960.826
and 1,581.142 ms in its own process. One of the foreground log writes
overlapped a 108.232 ms loop delay. During that delay the scheduler
thread was in the console sink's write and its Linux wait channel was
`do_get_write_access`. An earlier launch of the diagnostic stopped
before starting a service because the interpreter lacked `memfd_create`.
The repeat used a private temporary shared-memory file.

The [storage control](writeback.py) appends 128-byte records to a second
file on the same ext4 volume while a worker synchronizes 270 MiB. Run
`python -B -m native.benches.writeback --intervals 0 16 16 0 0 16`.
The first case uses one final sync. The second adds intermediate syncs.
Each entry below is a separate trial in milliseconds.

| Sync interval | Total | Longest sync | Longest concurrent append |
| --- | ---: | ---: | ---: |
| Final only | 879.499 | 800.588 | 5.010 |
| 16 MiB | 1,643.870 | 117.059 | 1.375 |
| 16 MiB | 1,838.705 | 150.937 | 2.013 |
| Final only | 1,708.863 | 1,629.585 | 3.631 |
| Final only | 1,574.283 | 1,488.104 | 2.186 |
| 16 MiB | 1,819.296 | 142.042 | 2.343 |

Four additional final-only trials with `--lead-ms 4100 --cadence-ms 200`
peaked at 75.792 ms per append. The earlier anonymous-file probes saw
up to 2,921.582 ms of sync time. None reproduced the second-long loop
delays in a separate writer. Extra syncs increased median elapsed time
in the named-file comparison and the effect on service latency remains
unproved. Keep the durable publication and logging policies unchanged.
The [four regression cases](../tests/python/test_writeback_bench.py)
check partial, exact and unsplit sync boundaries and failure cleanup.

## Reducing automatic collections between large pages

Two of three standard development trials exceeded the supplemental
250 ms loop limit. The maxima were 254.721, 103.400 and 258.413 ms.
The third interval overlapped a 265.442 ms generation 1 collection in
CPython 3.14.3. The first trial had no collection trace.
One wide trial that suppressed only the explicit young collections
failed to improve the tail. Its longest automatic collection coincided
with 246.732 ms of lag. Retain the per-page young collection.

On CPython 3.14.0 through 3.14.4, for streams selecting at least 50,000
paths, the [existing GC adjustment](../../src/takler/server/full_snapshot.py)
also leaves space for 16,000 net allocations between automatic scans.
The allocation threshold and old-generation setting are process-wide.
The change applies to both state owners during large reads. Disabled
automatic GC, larger allocation thresholds and an already high old
threshold are respected. The last large reader releases the adjustment
on completion, cancellation, expiry or shutdown. A later setting chosen
by the application takes precedence. No byte, lease or time limit changed.

An initial 100,000-task control with the proposed setting recorded
92.882 ms maximum lag for standard fields and 186.127 ms for wide fields.
The corresponding peak RSS values were 2,320.59 and 4,021.27 MiB through
recovery in the host process. The [lifecycle tests](../../tests/integration/server/test_full_snapshot.py)
and focused snapshot, transport, client and instrumentation checks
passed 84 cases.

In the non-injected repeats, all three standard maxima were under
92 ms and the two wide maxima were under 192 ms. The longest observed
generation 1 collection during the active checks was 0.002 ms.
Generation 0 work still accounted for about 190 ms on the wide tree.

## Concurrent full readers on a changing version

Run `TAKLER_CORE_BACKEND=rust python -B -m native.benches.live_full`
for standard fields and add `--wide` for the unique 2,048-character
parameters. Use a fresh process per trial. [The driver](live_full.py)
holds two real gRPC readers at the first page of different revisions.
The stream sees the final task unsuspended at revision 1.
The assembler pins its suspended state at revision 2. The task has
status complete throughout. A checkpoint of the suspended state starts
before both readers continue. Real Suspend and Resume calls then run
with a 200 ms pause between responses and the next command. The final
scoped read must see the resumed task. The restored checkpoint must
still contain the suspended state. Read barriers and contention
distinguish this exercise from the [fixed controls](full_service.py).

Before the two live reads, the driver holds two real path selections
in workers and two in line, then checks that a fifth RPC is refused.
It separately checks refusal of a third lease for the same owner.
One client closes after a single node. Another cancels after its first
page, at 296 standard or 82 wide nodes. Both slots must be usable again.

These five consecutive development runs used the repair at
`58dd98b2d42a`. The observer covers queue pressure through the final
scoped read and a 50 ms drain. Its save window extends from the last
absence check through completion of the matching publication.
Synchronous fixture construction, independent restore and shutdown
are outside the loop interval. The high-water mark includes recovery
in the host process and excludes the checkpointer process.

| Fields | Edits / in save | Loop n / in save | p99 ms | Max ms | Save p99 ms | Save max ms | Host RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 90 / 15 | 1,910 / 293 | 15.245 | 89.526 | 18.793 | 22.875 | 2,320.71 |
| Wide | 126 / 23 | 2,917 / 472 | 5.149 | 182.061 | 4.858 | 6.521 | 4,019.44 |
| Standard | 92 / 15 | 1,957 / 314 | 15.018 | 87.300 | 15.018 | 21.472 | 2,318.48 |
| Wide | 122 / 22 | 2,843 / 457 | 4.899 | 190.999 | 4.322 | 6.621 | 4,012.86 |
| Standard | 90 / 17 | 1,926 / 340 | 12.830 | 91.646 | 13.037 | 21.369 | 2,321.75 |

Five streams and three standard assemblies verified 100,101 nodes each.
The former used 307 standard or 1,134 wide page calls and received
47,866,139 or 255,223,113 JSON bytes. The standard assemblies took 307
page calls and received 47,866,138 bytes. Both wide assemblies hit the
client's existing 640 MiB expanded-record budget after 713 pages and
160,570,463 bytes. Each attempt also made one capability call and one
cancellation. No transport retry was needed. Keep using the public
`iter_full_snapshot` API through its completion record for this wide
shape. The two refusals count as incomplete assemblies.

All five files restored, at 74,783,599 or 282,483,599 bytes by shape.
The sampled high for reserved leases plus cache was 1,477,456,422 bytes
against 1,610,612,736. The largest cache charge was 201,323,829 against
201,326,592 bytes. Weak references to all 520 superseded versions cleared
before recovery across the five trials. Each trial ended with no leases,
waiters or worker reservations and dropped the cache on close. A separate
[retention run](retention.py) using `--nodes 3000 --cycles 4` verified that
abandoned leases expire on the shortened timers and release their roots.

## Strict import before Rust registration

The [original strict admission trial](service-costs.md#cold-costs)
spent 208.318 of its 216.093 build seconds on eager Python binding.
The serialized Bunch API constructs Python ASTs before a scheduler can
select Rust. Its cost is separate from the staged service Load.

Reuse the LALR parser from checkpoint validation for simple symbolic
comparisons. It uses the same Lark grammar and the same transformer.
A lexical hint only selects the parser. Ambiguous keyword operators,
complex inputs and parse errors use the original general parser and
its diagnostics. Each call still builds an independent AST. Strict
binding and reference checks run before returning the candidate.

On a fresh 3,000-waiter input built by [schedule.py](schedule.py),
binding fell from 5.288 to 0.197 seconds and construction from 5.492 to
0.391 seconds. On the original 11,383,773-byte 100,000-waiter input,
binding took 6.775 seconds inside a 13.826 second build. Setup took
9.150 seconds including 1.886 seconds of registration. Warmup took
7.071 ms. Releases of 0, 10 and 1,000 tasks preserved order, attempts,
claims and the read version. Peak RSS was 1,283,456 KiB. These are
single cold observations on the development host.

The [property and regression tests](../../tests/unit/core/expression/test_literal_comparisons.py)
compare AST types, token positions, ambiguous cases, independent objects
and syntax error details. A separate seeded comparison of 12,000 inputs
against the general parser matched all 4,946 accepted ASTs and all 7,054
rejections, including 1,598 fast attempts falling back for diagnostics.
The core, serialization, checkpoint and native binding selection passed
567 tests each with Rust selected and with the environment variable
unset.

## Frozen performance build

Use the [installed pair and regression results](../tests/performance-revalidation.md)
for the formal retest. Both original Python service entry points,
both full test runs, both transports and all 45 non-capacity scenario
executions passed with the recorded skips. All four interpreter versions
passed the installation and recovery matrix. The runtime is frozen at
`4228144252b9`. Earlier development timings remain diagnostic.

## Opening a query during bulk publication

The [failed CAP-003 warmup](capacity-retest.md#cap-003-initial-warmup-failure)
exposed a gap in the read path. Replace can yield while the new immutable
rows are being assembled. A first summary page can still read the previous
published version. A first full page and both delta paths instead requested
a private pin, which must refuse an open transaction.

The [regression](../tests/python/test_bulk_projection.py) holds a real
Replace inside its merge worker and opens a full stream, an unchanged delta
and a changed delta in separate tests. All three returned the same
`state_changing` error on the installed `4228144252b9` package.
[Query pins](../../src/takler/serialization/version.py) now share the
published version only during assembly and only when its revision still
matches the committed change journal. A pending local edit cannot label
an older root with a newer revision. Saving still requires a private pin.
The first stream kept all 601 scoped nodes across the commit, including
the last old task. The next stream saw all five replacement nodes.
Both delta cases advanced only at commit. The four new cases and the
affected reader, version, checkpoint and command checks passed in a
selection of 533 tests each with Rust selected and with the default.
No retries, waits, worker limits or request deadlines changed.

### Verification across the service boundary

The [two-client regression](../tests/python/test_transports.py)
uses the installed scheduler with 1,000 background tasks. One client
replaces a separate Flow. While the merge worker is held, the second
client opens the full view and reads the previous summary revision
with transport retries disabled. Its original 1,005 paths must match.
After publication the new full view must include the last replacement
task and omit the old one. The held view must keep its original data.

Both the gRPC and HTTP runs failed with
`resource_exhausted: state_changing` on the first full read with
`4228144252b9`. The same assertions passed on both transports in each
of five fresh runs with `fb6b59234e73`. All four direct concurrency
cases also passed in 12 fresh runs. With both socket regressions added,
the installed native selection passed 232 tests. These barrier tests
establish ordering and consistency. They do not measure latency.

## Capacity after the query repair

The [repeat on the installed pair](capacity-retest.md#repeat-on-the-query-repair)
passed all five workload checks including the full two-hour run.
The 100k halted build and ten-cycle monitor had whole-run loop maxima
of 170.634 and 133.306 ms. The latter had 52 successful child commands
at 182.955 ms p95, with none overlapping a save. The earlier failed
warmup and the revised run are reported separately.

## Scanning observer and single-Flow Begin

The [paired retest](cost-retest.md#single-flow-service-loop) found a
3,755.080 ms Begin delay on the installed query repair. The earlier
change to [control qualification](../../src/takler/server/run_effect.py)
protected against per-instance overrides of target lookup, but also
disqualified the instance wrapper that counts scheduling batches in
[service_loop.py](service_loop.py). The large CAP-004 observer wraps
the class's `run` method and did not expose this second case.

Repeated the 100k waiter fixture with CPython monitoring events at
the return of `controlled_native` and the entry and return of
`batch._snapshot`. For the control only, omit the instance assignment
to `_flow_work` and wait for source submission instead of counting
completed scans. The same server, heartbeat and root reader still run
during both commands. Times are milliseconds.

| Version and observation | Before copy | After copy | Begin wall | Begin lag p99 | Begin lag max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Query repair with batch counter | 1,661.655 | 1,819.694 | 11,098.89 | 9.533 | 3,599.929 |
| Query repair without counter | — | — | 7,540.40 | 9.182 | 106.936 |
| Development fix with counter | — | — | 7,348.26 | 9.705 | 100.925 |

A synchronous built-in Begin, Suspend or Resume does not dispatch
`run` or `_flow_work`. Ignore only these two scheduling entry points
when comparing the class and instance for those controls. Keep target
lookup, the command methods, the tracker, the store and all other
checks. The separate RUN qualification still checks all methods.
No timing driver was changed.

The [expanded regression](../tests/python/test_background_load.py)
caught ten whole-tree copies in each of the class and instance scan
cases on the installed package. Both now use native change evidence.
Replacing the target lookup still forces two copies and records the
actual changed node. All 74 selected control, projection, replacement
and effect tests passed with Rust enabled.

## Checkpoint worker after a service crash

The [installed runs](../tests/performance-revalidation.md#application-runs-with-the-scheduling-observer-repair)
exposed a process leak after a successful asynchronous checkpoint
followed by a forced server exit. The idle encoder and resource tracker
still occupied 53,560 and 15,616 KiB of RSS after 212 seconds. The
parent can no longer close the pool and the worker retains a writer
to its own input queue. A successful restore did not detect this leak.

The [new regression](../tests/python/test_checkpoint_lifetime.py)
starts a server-side checkpoint manager in an isolated process group,
saves a real tree, kills only the owner and waits for EOF on the pipe
inherited by the worker and the tracker. The first test draft skipped
because the interpreter lacked process descriptor functions. The pipe
check reproduced a timeout at five seconds against the installed wheel.
It also verifies the saved tree and cleans up the group on failure.

The [encoder initializer](../../src/takler/server/checkpoint.py) now
starts one daemon thread per worker. It blocks on the multiprocessing
parent sentinel without polling. On parent death the worker exits,
including when idle. Only the parent can publish a prepared file.
Normal pool shutdown, plugin encoding in a thread, checkpoint ordering
and all budgets remain unchanged. A crash may still leave an unpublished
temporary file.

The new regression, backup rotation and background checkpoint tests
passed with both backend selections, 22 tests each. The eight existing
crash-window cases also passed. A check of open process output
descriptors found no remaining writers to that test directory.

## Unrounded latency checks

From the scheduler root run
`python -B native/benches/review.py --latency-checks PRIVATE_RUN`
on one completed CAP directory. The optional JSON section compares
each whole interval and its possible save subset independently against
the [original thresholds](acceptance.md). A closed interval touching
a save boundary is included. Missing groups and empty intersections
are `unmeasured`. The threshold checks use the unrounded nearest rank,
including the full child process time. The existing three-decimal
tables and the scenario verdict stay separate. A `within` result only
describes latency for the named group. Check the original verdict,
attempts, failures, cleanup, coverage and resources before making a
decision.

Replayed the [original joint run](joint.md#live-equal-revision-results),
[repaired control](joint-retest.md#live-equal-revision-control) and
[ten-cycle comparison](capacity-retest.md#cap-004-ten-cycles-with-100000-tasks).
Every original aggregate matched. The first run exceeded the loop
maximum in both populations, CLI p95 in both and CLI p99 overall.
The second had no measured breach. The third left CLI overlap
unmeasured. The [20 review checks](../tests/python/test_capacity_review.py)
include a one-nanosecond breach hidden by the displayed precision,
equality at every limit and a save subset that fails independently
of its parent population. This is an offline reader. It does not
alter the server, clock, deadlines or workload.
All 274 installed native tests passed with this addition.
