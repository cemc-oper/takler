# Reproducing the paired cost tables

Use the [installed comparison plan](roundtrip.md) on one machine. Keep two new private directories for observations and exports. The paired calculator consumes audited observations, with one JSON array for each phase. It does not run a service or infer a receiver from a package version. Recheck raw pages, identities, commands, real process receipts, clock sources and cleanup independently before marking a row valid.

Run the control command first and save its printed SHA-256 digest **before** measuring the candidate. The calculator opens outputs exclusively. A new campaign needs a new directory.

```sh
program=native/tools/reference/paired_costs.py
python3 -IB "$program" control "$PRIVATE/control.json" \
    "$PRIVATE/bounds.json" "$EXPORT" > "$PRIVATE/bounds.sha256"
python3 -IB "$program" measure "$PRIVATE/measure.json" \
    "$PRIVATE/bounds.json" "$EXPORT" --checksum "$(cat "$PRIVATE/bounds.sha256")"
```

## Observation contract

Each input has 470 distinct observations. Each row has `phase`, `sample` (a unique string within that phase), `valid` (true), `trial` (0 through 4), `warmup` (true only for trial 0), `role`, `side` and all five scope keys `extra`, `transport`, `cache`, `operation` and `group`. Use JSON null for inapplicable scope values. All rows require positive integer `wall_ns`, `cpu_ns` and `rss_kib`. Extra audit columns are retained by the evidence producer.

- The 240 query rows have `group=summary`, `operation=show`, `extra` of 0 or 80, `transport` of `grpc` or `http` and `cache` of `fresh` or `reuse`. Record `first_ns` and `service_ns` for both reads, and `build_ns` only for a fresh capture (null for reuse). Control roles are `s5-python`, `s5-standalone` and `s5-go`, each with sides `a` and `b`. Comparison roles are `s5-python`, `s5-go`, `s6-python`, `s6-go`, `s6-standalone` and `s6-combined`, with an empty side string. The prefix denotes the **server** release. All Python query clients use the same S6 main wheel.
- The 110 import and help rows have groups `pure`, `receiver`, `service` and `full`. Measure `import` and `help` in all four groups and `native` in the last three. Both control sides and comparison side `a` use `s5-pure`, `s5-standalone`, `s5-core` and `s5-full`, respectively. Comparison side `b` uses `s6-pure` for pure clients and `s6-combined` otherwise.
- The 120 workflow rows use group `workflow` and one of the two transports. Each service contributes `ready`, `status`, `init`, `reject`, `meter` and `complete`. Both control sides and comparison side `a` use `s5-server`. Comparison side `b` uses `s6-server`. Rejection is a valid observation only when the wrong attempt fails as expected and the job and slot remain unchanged.

## Outputs

`control-pairs.csv` has 804 differences defining 201 repeat bounds. `measure-pairs.csv` has 980 differences for 245 comparisons. The role used as the P01 baseline selects the corresponding same-client S5 bound. The same S6 pure Python reading appears in two comparisons. Count unique sample identifiers for workload totals.

`summary.csv` records the median of each arm, the median and range of paired savings, the median of each pair's percentage saving, the counts in each direction and the frozen bound. `lower` denotes a supported reduction in cost, `higher` an increase and `unconfirmed` an inconclusive result by the [decision rule](roundtrip.md#decisions). Subtracting the two arm medians need not reproduce the median of paired savings. Report exact installed and wheel bytes by distribution separately. Keep diagnostics, invalid trials and supplementary runs out of all three tables.
