# Public snapshot oracle

An operator can read the selected subtree, its parameter sources in nearest-first order and service context. Child credentials authorize no monitoring. A depth boundary limits visible edges. A hidden value has a redaction marker and no value key. A visible null still shadows a parent. Zero, false, empty text and an empty collection remain distinct. A group replaces its prior contents in full, including removals. An omitted group in a field update remains unchanged.

| Group | Public values and lifetime |
| --- | --- |
| summary | Path, parent, ordered children, name, kind, registered type, status, suspension, flow generation and attempt. Removing a path retires the whole identity. |
| definition | Trigger and completion expressions, times, repeat, named event and meter bounds, limits and claims, visible script reference. Recompute after replacement. |
| parameters | Ordered user and generated entries by source. Include ancestor context once for a scoped view. Recompute inherited values after changes to a source. |
| runtime | Begin, calendar, try number, attempt, Init ID, timestamps, failure and unknown outcomes, values, occupancy and dependency releases. Clear old execution fields on a new attempt. |
| artifacts | Authorized anticipated or current job, output and Orvix references. Hide paths derived from hidden roots. No file contents or recovery secrets. |
| service | One root record with status, causes, message, checkpoint time, restore summary and generated defaults, also on scoped views. |

Only a registered public projection may describe an extension. A private codec alone yields an explicit unsupported result. Never serialize private codec payloads, credentials or raw plugin diagnostics. [The local fixture](../../unit/server/test_monitor_public.py) tests both visible and hidden paths against a full export.

| Explanation | Evidence | Invalidated by |
| --- | --- | --- |
| Not begun or paused | Published flow, service causes and ancestor flags | Begin, restart or resume |
| Time, trigger and completion checks | Last native check with its sample time and version. A false completion condition alone does not block execution. | Clock or input change, dependency release or recheck |
| Business Limit | Last actual token check | Token or identity change |
| Local capacity | Explicit unsuccessful Shell reservation before an attempt | Reservation, cancellation or reconsideration. Overflow scan ranges imply no individual verdict. |
| Authorized, spawned | Recorded authorization and process boundary separately | Cancellation, conclusive response or new attempt |
| Unknown, failed, initialized | Lost response, definitive failure or valid Init for the same attempt | New evidence for that attempt or a change of identity |

Bind observations to service, generation, path, attempt, tree version and observation sequence. Show an unverified state when no valid check exists. Keep only categories for restricted references. A sidecar or process ID alone cannot establish acceptance. Readers must never run hooks, submit, release tokens or wake the scheduler.
