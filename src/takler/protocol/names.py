"""Command and metadata names shared by both transports and their clients."""

from enum import Enum


class Command(str, Enum):
    """The name of one of the seventeen commands, as the envelope carries it.

    The values are the CLI words -- ``init`` .. ``coroutine`` -- because they
    are the one command surface already shared by both clients, and because
    the HTTP transport addresses a command as ``POST /v1/commands/{command}``.
    The gRPC encoding never transmits them: there the method name of the RPC
    plays this role, and the gRPC adapter maps between the two.
    """

    INIT = "init"
    COMPLETE = "complete"
    ABORT = "abort"
    EVENT = "event"
    METER = "meter"
    REQUEUE = "requeue"
    SUSPEND = "suspend"
    RESUME = "resume"
    RUN = "run"
    FORCE = "force"
    FREE_DEP = "free-dep"
    LOAD = "load"
    REPLACE = "replace"
    BEGIN = "begin"
    PING = "ping"
    COROUTINE = "coroutine"
    SERVER_STATUS = "server-status"
    SERVER_HALT = "server-halt"
    SERVER_RESUME = "server-resume"


READ_ONLY = frozenset({"ping", "coroutine", "server-status"})

#: gRPC metadata key carrying the Job_Password of a Child_Command
#: (Requirement 6.1).
METADATA_KEY_JOB_PASSWORD: str = "takler-pass"

#: gRPC metadata key carrying the Operator_Secret of an Operator_Command
#: (Requirement 6.1).
METADATA_KEY_SECRET: str = "takler-secret"

#: gRPC metadata key carrying the OS user name of the caller of an
#: Operator_Command (Requirement 6.1).
METADATA_KEY_USER: str = "takler-user"
