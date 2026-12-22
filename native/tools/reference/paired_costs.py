"""Freeze repeat bounds before comparing installed summary and command costs.

The input is an audited JSON array of one row per observation. No timing
sample can substitute for an absent cell, including diagnostics or warmups.
"""

import argparse
from collections import defaultdict
import csv
from hashlib import sha256
import json
from pathlib import Path
from statistics import median

TRIALS = (0, 1, 2, 3, 4)
COSTS = ("wall_ns", "cpu_ns", "rss_kib")
SCOPES = ("extra", "transport", "cache", "operation", "group")
CLIENTS = ("python", "standalone", "go")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def query_layout(phase):
    for extra in (0, 80):
        for transport in ("grpc", "http"):
            for cache in ("fresh", "reuse"):
                for client in CLIENTS:
                    if phase == "control":
                        for side in ("a", "b"):
                            yield (
                                (extra, transport, cache, "show", "summary"),
                                "s5-" + client,
                                side,
                            )
                    else:
                        yield (
                            (extra, transport, cache, "show", "summary"),
                            "s6-" + client,
                            "",
                        )
                        if client != "standalone":
                            yield (
                                (extra, transport, cache, "show", "summary"),
                                "s5-" + client,
                                "",
                            )
                if phase == "measure":
                    yield (
                        (extra, transport, cache, "show", "summary"),
                        "s6-combined",
                        "",
                    )


def process_layout(phase):
    for side in ("a", "b"):
        candidate = side == "b" and phase == "measure"
        for group, old in (
            ("pure", "pure"),
            ("service", "core"),
            ("full", "full"),
            ("receiver", "standalone"),
        ):
            role = (
                "s6-" + ("pure" if group == "pure" else "combined")
                if candidate
                else "s5-" + old
            )
            for operation in ("import", "help", "native"):
                if operation == "native" and group == "pure":
                    continue
                yield (None, None, None, operation, group), role, side
        for wire in ("grpc", "http"):
            for operation in ("ready", "status", "init", "meter", "complete", "reject"):
                yield (
                    (None, wire, None, operation, "workflow"),
                    "s6-server" if candidate else "s5-server",
                    side,
                )


def metrics(row):
    result = list(COSTS)
    if row["operation"] == "show":
        result.extend(("first_ns", "service_ns"))
        if row["cache"] == "fresh":
            result.append("build_ns")
    return result


def table(rows, phase):
    require(phase in ("control", "measure"), "Invalid phase")
    layout = [*query_layout(phase), *process_layout(phase)]
    expected = {(*key, trial) for key in layout for trial in TRIALS}
    data = {}
    samples = set()
    for r in rows:
        scope = tuple(r[k] for k in SCOPES)
        key = (scope, r["role"], r["side"], r["trial"])
        require(
            key in expected and key not in data, "Unexpected or duplicate observation"
        )
        require(
            r["phase"] == phase
            and type(r["trial"]) is int
            and r["warmup"] is (r["trial"] == 0),
            "Mixed phases",
        )
        require(r["valid"] is True, "Invalid evidence")
        require(
            isinstance(r["sample"], str) and r["sample"] and r["sample"] not in samples,
            "Reused sample",
        )
        samples.add(r["sample"])
        for name in metrics(r):
            require(type(r[name]) is int and r[name] > 0, "Missing positive metric")
        if r["operation"] == "show":
            require(
                (r["build_ns"] is None) == (r["cache"] == "reuse"),
                "Wrong capture count",
            )
            require(
                r["first_ns"] <= r["service_ns"] <= r["wall_ns"],
                "Inconsistent service time",
            )
        data[key] = r
    require(expected == data.keys(), "Incomplete sample matrix")
    return data


def pairs(data, phase):
    """Yield matched rows in trial order. Exclude warmups at the source."""
    from_layout = [*query_layout(phase), *process_layout(phase)]
    for scope, role, side in from_layout:
        if side == "b":
            continue
        if phase == "control":
            case, other, target = "control", role, "b"
        elif side == "a":
            peer = next(r for s, r, pos in from_layout if s == scope and pos == "b")
            case = (
                "P04" if scope[3] in {"init", "meter", "complete", "reject"} else "P03"
            )
            other, target = peer, "b"
        elif role in ("s6-python", "s6-standalone"):
            case, other, target = "P01", "s6-combined", ""
        elif role in ("s5-python", "s5-go"):
            case, other, target = "P02", role.replace("s5-", "s6-"), ""
        else:
            continue
        for trial in TRIALS[1:]:
            left, right = (
                data[scope, role, side, trial],
                data[scope, other, target, trial],
            )
            for name in metrics(left):
                yield dict(
                    case=case,
                    **dict(zip(SCOPES, scope, strict=True)),
                    metric=name,
                    trial=trial,
                    baseline=role,
                    candidate=other,
                    before=left[name],
                    after=right[name],
                    saving=left[name] - right[name],
                    before_id=left["sample"],
                    after_id=right["sample"],
                )


def reference(pair):
    role = pair["baseline"]
    if pair["case"] == "P01":
        role = role.replace("s6-", "s5-")
    return json.dumps(
        [role, pair["metric"], *[pair[k] for k in SCOPES]], separators=(",", ":")
    )


def freeze(paired):
    values = defaultdict(list)
    for pair in paired:
        require(pair["case"] == "control", "Not a repeat control")
        values[reference(pair)].append(pair["saving"])
    require(values and all(len(v) == 4 for v in values.values()), "Missing repeat")
    return {k: max(map(abs, v)) for k, v in sorted(values.items())}


def summarize(paired, bounds):
    columns = ("case", *SCOPES, "metric", "baseline", "candidate")
    groups = defaultdict(list)
    for item in paired:
        require(item["case"] != "control", "Control in comparison")
        groups[tuple(item[k] for k in columns)].append(item)
    result = []
    for key, values in groups.items():
        require([r["trial"] for r in values] == [1, 2, 3, 4], "Unmatched trials")
        limit = bounds[reference(values[0])]
        differences = [r["saving"] for r in values]
        change = median(differences)
        faster = sum(d > 0 for d in differences)
        slower = sum(d < 0 for d in differences)
        decision = "unconfirmed"
        if change > limit and faster >= 3:
            decision = "lower"
        elif change < -limit and slower >= 3:
            decision = "higher"
        result.append(
            dict(
                **dict(zip(columns, key, strict=True)),
                before=median(r["before"] for r in values),
                after=median(r["after"] for r in values),
                median_saving=change,
                minimum=min(differences),
                maximum=max(differences),
                median_percent=median(100 * r["saving"] / r["before"] for r in values),
                faster=faster,
                slower=slower,
                repeat_bound=limit,
                decision=decision,
            )
        )
    return result


def save(path, rows):
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["control", "measure"])
    parser.add_argument("observations", type=Path)
    parser.add_argument("bounds", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--checksum")
    args = parser.parse_args()
    data = table(json.loads(args.observations.read_bytes()), args.phase)
    paired = list(pairs(data, args.phase))
    if args.phase == "control":
        with args.bounds.open("x") as stream:
            json.dump(freeze(paired), stream, indent=2)
        print(sha256(args.bounds.read_bytes()).hexdigest())
    else:
        raw = args.bounds.read_bytes()
        require(sha256(raw).hexdigest() == args.checksum, "Repeat bounds changed")
        save(args.output / "summary.csv", summarize(paired, json.loads(raw)))
    save(args.output / f"{args.phase}-pairs.csv", paired)


if __name__ == "__main__":
    main()
