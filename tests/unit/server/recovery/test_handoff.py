import json
from dataclasses import asdict

import pytest

from takler.server.recovery.handoff import check, main


def evaluate(lab, **kwargs):
    params = dict(
        source_api=10,
        target_api=9,
        target_build="a" * 64,
        source_stopped=True,
        final_saved=True,
    )
    return check(lab.path, lab.config.recovery, **{**params, **kwargs})


def files(lab):
    return {
        p.name: (p.stat().st_mtime_ns, p.read_bytes())
        for p in lab.root.iterdir()
        if p.is_file()
    }


@pytest.mark.parametrize("source", ["primary", "only_backup", "bad_primary"])
def test_both_directions_use_real_selection_and_leave_every_copy_unchanged(lab, source):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    if source != "primary":
        lab.path.replace(lab.manager.backup_file)
        if source == "bad_primary":
            lab.path.write_bytes(b"bad")
            lab.path.chmod(0o600)
    before = files(lab)
    for src, dst in [(9, 10), (10, 9)]:
        result = evaluate(lab, source_api=src, target_api=dst)
        assert (
            result.status == "eligible" and result.in_flight == 1 and not result.pending
        )
        assert result.selected == ("primary" if source == "primary" else "backup")
        assert (
            evaluate(lab, source_api=src, target_api=dst, expected=result.revision)
            == result
        )
    assert files(lab) == before


def test_handoff_binds_exact_target_receipts_and_both_files(lab):
    lab.seed("queued")
    lab.publish()
    old = evaluate(lab)
    assert old.status == "eligible"
    assert (
        evaluate(lab, target_build="b" * 64, expected=old.revision).status == "blocked"
    )
    assert (
        evaluate(lab, source_api=9, target_api=10, expected=old.revision).status
        == "blocked"
    )
    lab.publish()
    assert "stale_check" in evaluate(lab, expected=old.revision).blockers
    new = evaluate(lab)
    lab.path.write_bytes(lab.raw + b" ")
    assert "stale_check" in evaluate(lab, expected=new.revision).blockers
    for changes in [
        dict(target_api=8),
        dict(final_saved=False),
        dict(source_stopped=False),
        dict(target_build="unverified"),
    ]:
        assert evaluate(lab, **changes).status == "blocked"


def test_only_protected_targets_can_inspect_a_missing_live_job(lab):
    lab.seed("queued")
    lab.add("intent", "accepted", "started")
    lab.publish()
    before = files(lab)
    blocked = evaluate(lab)
    assert blocked.status == "blocked" and "missing_attempt" in blocked.blockers
    assert blocked.pending == 1
    assert files(lab) == before
    lab.manager.operations_file.unlink()
    assert evaluate(lab).status == "blocked"
    lab.manager.operations_file.with_suffix(".ops.pending").unlink()
    before = files(lab)
    assert evaluate(lab, source_api=9, target_api=10).status == "protected_only"
    assert files(lab) == before
    lab.publish(fenced=False)
    assert evaluate(lab, source_api=9, target_api=10).status == "blocked"


def test_cli_eligible_stale_and_unreadable(lab, capsys):
    lab.seed("queued")
    lab.publish()
    args = [
        "--checkpoint",
        str(lab.path),
        "--receipt-file",
        str(lab.file),
        "--submitter",
        "executor",
        "--scope",
        "cycle-00Z/1",
        "--source-api",
        "10",
        "--target-api",
        "9",
        "--target-build",
        "a" * 64,
        "--source-stopped",
        "--final-saved",
    ]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == json.loads(
        json.dumps(asdict(evaluate(lab)))
    )
    assert main([*args, "--expected", "x"]) == 3
    lab.path.unlink()
    assert main(args) == 3


def test_anchor_is_required_even_after_a_verified_non_start(lab):
    import asyncio
    from uuid import uuid4
    from takler.protocol.recovery_v1 import Cancel

    settings = lab.enable_cancellation()
    lab.seed("submitted")
    lab.add("intent", "not_started")
    lab.publish()
    op = Cancel(
        op="cancel",
        version=1,
        instance=lab.manager.instance,
        operation=str(uuid4()),
        path="/f/a",
        generation=lab.gen,
        attempt=lab.attempt,
        reason="non-start",
    )
    actor = lab.manager.cancellations
    actor.start = lambda: None
    assert asyncio.run(lab.server.recovery.local(op)).phase == "registered"
    assert "cancel_pending" in evaluate(lab).blockers
    asyncio.run(actor.review(op.operation))
    assert evaluate(lab).status == "eligible"
    lab.config.recovery = settings.model_copy(update={"cancel_directory": None})
    assert "cancel_anchor_required" in evaluate(lab).blockers
    lab.config.recovery = settings
    lab.manager.ledger.anchor.unlink()
    assert "cancel_record_mismatch" in evaluate(lab).blockers


def build_manifest(release, minor="3.14"):
    abi = "cpython-" + minor.replace(".", "") + "-x86_64-linux-gnu"
    tag = "cp" + minor.replace(".", "")
    site = f"lib/python{minor}/site-packages/"

    def wheel(name, version, **extra):
        suffix = "py3-none-any" if name == "takler" else f"{tag}-{tag}-linux_x86_64"
        return dict(
            version=version,
            origin=f"{site}{name}/__init__.py",
            wheel=f"{name}-{version}-{suffix}.whl",
            sha256=checksum([name, version]),
            **extra,
        )

    core = "takler_core_native"
    old = release == "S5"
    packages = dict(
        takler=wheel("takler", "1.0" if old else "1.1"),
        takler_core_native=wheel(core, "0.1.5" if old else "0.1.6", service_api=10),
    )
    doc = dict(
        python=minor + ".3",
        target=dict(
            python=minor, implementation="cpython", abi=abi, platform="linux-x86_64"
        ),
        packages=packages,
        locks={"uv.lock": "a" * 64, "native/Cargo.lock": "b" * 64},
    )
    if old:
        packages["takler_summary_kernel"] = wheel(
            "takler_summary_kernel", "0.1.0", api=1
        )
    else:
        doc.update(format=2, commit="c" * 40)
        packages[core].update(
            summary_api=1,
            library=f"{site}{core}/{core}.{abi}.so",
            library_sha256="d" * 64,
        )
    return doc


def checksum(obj):
    from hashlib import sha256

    return sha256(json.dumps(obj).encode()).hexdigest()


def pins(lab, source, target):
    args = dict(target_api=10)
    for role, doc in (("source", source), ("target", target)):
        path = lab.root / (role + ".json")
        path.write_text(json.dumps(doc))
        path.chmod(0o600)
        args[role + "_manifest"] = path
        args[role + "_build"] = checksum(doc)
    return args


@pytest.mark.parametrize("src,dst", [("S5", "S6"), ("S6", "S5")])
def test_api_ten_checks_both_releases_and_old_receipts(lab, src, dst):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    src_doc = build_manifest(src)
    dst_doc = build_manifest(dst)
    args = pins(lab, src_doc, dst_doc)
    original = files(lab)
    result = evaluate(lab, **args)
    assert result.status == "eligible" and result.in_flight == 1
    assert (result.source_release, result.target_release) == (src, dst)
    assert (result.source_build, result.target_build) == (
        checksum(src_doc),
        checksum(dst_doc),
    )
    assert evaluate(lab, expected=result.revision, **args) == result
    assert files(lab) == original
    for key in ("source_stopped", "final_saved"):
        assert evaluate(lab, **args, **{key: False}).status == "blocked"
    for role in ("source", "target"):
        changed = build_manifest(src if role == "source" else dst)
        changed["locks"]["uv.lock"] = "e" * 64
        revised = (
            pins(lab, changed, dst_doc)
            if role == "source"
            else pins(lab, src_doc, changed)
        )
        assert evaluate(lab, **args).blockers == ("incompatible_target",)
        assert (
            "stale_check" in evaluate(lab, expected=result.revision, **revised).blockers
        )
    assert (
        "stale_check"
        in evaluate(
            lab, expected=result.revision, **pins(lab, dst_doc, src_doc)
        ).blockers
    )


@pytest.mark.parametrize(
    "issue",
    [
        "no_pins",
        "unknown",
        "absent",
        "alias",
        "public",
        "oversize",
        "same",
        "mixed",
        "api",
        "summary",
        "legacy",
        "lock",
        "abi",
        "wheel",
        "hash",
        "version",
        "duplicates",
        "unreadable",
        "malformed",
        "old_api",
    ],
)
def test_reject_unproven_same_api_crossings(lab, issue):
    left, right = build_manifest("S5"), build_manifest("S6")
    core = right["packages"]["takler_core_native"]
    if issue == "no_pins":
        assert evaluate(lab, target_api=10).blockers == ("incompatible_target",)
        return
    elif issue == "same":
        right = build_manifest("S5")
    elif issue == "mixed":
        right["packages"]["takler"] = left["packages"]["takler"]
    elif issue == "unknown":
        core["version"] = "0.1.7"
    elif issue == "api":
        core["service_api"] = 9
    elif issue == "summary":
        core["summary_api"] = True
    elif issue == "legacy":
        del left["packages"]["takler_summary_kernel"]
    elif issue == "lock":
        right["locks"] = {}
    elif issue == "abi":
        right = build_manifest("S6", "3.11")
    elif issue == "wheel":
        core["wheel"] = "../" + core["wheel"]
    elif issue == "hash":
        core["library_sha256"] = "ab"
    elif issue == "version":
        right["format"] = 3
    elif issue == "malformed":
        right["packages"] = None
    args = pins(lab, left, right)
    path = args["target_manifest"]
    if issue == "absent":
        del args["source_build"]
    elif issue == "alias":
        other = path.rename(path.with_suffix(".other"))
        path.symlink_to(other)
    elif issue == "public":
        path.chmod(0o644)
    elif issue == "oversize":
        path.write_bytes(b" " * 65537)
    elif issue == "unreadable":
        path.unlink()
    elif issue == "old_api":
        args["target_api"] = 9
    elif issue == "duplicates":
        from hashlib import sha256

        path.write_text('{"format":2,' + path.read_text()[1:])
        args["target_build"] = sha256(path.read_bytes()).hexdigest()
    result = evaluate(lab, **args)
    assert result.status == "blocked" and result.blockers == ("incompatible_target",)


def test_release_cli_requires_both_pins_and_remains_read_only(lab, capsys):
    lab.seed("queued")
    lab.add("intent", "accepted", "started")
    lab.publish()
    env = pins(lab, build_manifest("S6"), build_manifest("S5"))
    args = [
        "--checkpoint",
        str(lab.path),
        "--receipt-file",
        str(lab.file),
        "--submitter",
        "executor",
        "--scope",
        "cycle-00Z/1",
        "--source-api",
        "10",
        "--source-stopped",
        "--final-saved",
    ]
    for name, value in env.items():
        args.extend(["--" + name.replace("_", "-"), str(value)])
    original = files(lab)
    assert main(args) == 1
    verdict = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert (
        verdict["status"] == "protected_only"
        and "missing_attempt" in verdict["blockers"]
    )
    assert verdict["source_release"] == "S6" and verdict["target_release"] == "S5"
    assert main([*args, "--expected", "stale"]) == 3
    start = args.index("--source-build")
    assert main(args[:start] + args[start + 2 :]) == 3
    assert files(lab) == original
