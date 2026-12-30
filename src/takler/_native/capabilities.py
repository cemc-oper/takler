"""Independent native contracts. A service API cannot identify a receiver."""


def _version(module, name, expected):
    value = getattr(module, name, None)
    return type(value) is int and value == expected


def supports_summary(native, *, standalone=False):
    if not _version(native, "API_VERSION" if standalone else "SUMMARY_API", 1):
        return False
    api = native if standalone else getattr(native, "summary", None)
    kernel = getattr(api, "Kernel", None)
    if not callable(kernel) or not all(
        callable(getattr(kernel, name, None))
        for name in ("prepare", "stage_validated", "append", "finish", "counts")
    ):
        return False
    errors = tuple(
        getattr(api, name, None)
        for name in ("Fallback", "AssemblyError", "BudgetError")
    )
    return all(
        isinstance(error, type) and issubclass(error, ValueError) for error in errors
    ) and len(set(errors)) == len(errors)


def supports_embedded(native):
    server = getattr(native, "EmbeddedServer", None)
    return (
        _version(native, "EMBEDDED_API", 2)
        and callable(server)
        and all(
            callable(getattr(server, method, None))
            for method in (
                "request",
                "wait",
                "register_python",
                "prune_tasks",
                "configure_shell",
                "register_shell",
                "listen",
                "rotate_token",
                "take",
                "progress",
                "cancelled",
                "close",
            )
        )
    )


def supports_recovery(native):
    return _version(native, "SERVICE_API", 10) and callable(
        getattr(native, "validate_recovery", None)
    )


def supports_service(native):
    if not supports_recovery(native) or not all(
        callable(getattr(native, name, None))
        for name in (
            "LiveCore",
            "accepts_report",
            "PublicVersion",
            "delta_paths",
        )
    ):
        return False
    if not callable(getattr(native.PublicVersion, "monitor_rows", None)):
        return False
    for method in (
        "read",
        "pin",
        "audit_recovery",
        "edit_limit",
        "write",
        "service",
        "set_service",
        "protect_attempt",
        "release_attempt",
        "protect_recovery",
        "release_recovery",
        "resolve_missing",
        "commit",
        "commit_schedule",
        "command",
        "candidate_ready",
        "observations",
        "prepare_candidate",
        "prepare",
        "authorize",
        "settled",
        "release",
        "report",
        "child_attribute",
        "accepts",
        "can_launch",
        "pending",
        "ready",
        "evaluate",
        "next_boundary",
        "walk",
        "visit",
    ):
        if not callable(getattr(native.LiveCore, method, None)):
            return False
    return True
