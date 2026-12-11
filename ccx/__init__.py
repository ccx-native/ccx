"ccx package.\n\nPublic Python API:\n\n    from ccx import CcxClient\n    cx = CcxClient()\n\n    from ccx import CodexClient\n    codex = CodexClient()\n\n    from ccx import WorkerClient\n    workers = WorkerClient()      # one lifecycle for either engine\n\n    from ccx import controller, current, task\n    # durable task-specific Python orchestration, launched by `ccx controller`\n\nSee :mod:`ccx.client` and :mod:`ccx.codex.client` for the clients,\n:mod:`ccx.types` and :mod:`ccx.codex.types` for returned dataclasses, and\n:mod:`ccx.errors` for the shared typed exception hierarchy. Each client drives\nits engine's same on-disk sessions; durable controllers reference those real\nworkers without creating another worker type.\n"

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

# Public names load on first use. Claude runs `ccx hooks-relay` synchronously
# on every hook, and importing the clients here cost it about 80 ms each time.
_LAZY = {
    "CcxClient": "ccx.client",
    "CodexClient": "ccx.codex.client",
    "AgyClient": "ccx.agy.client",
    "CodexApprovalResult": "ccx.codex.types",
    "CodexCompactResult": "ccx.codex.types",
    "CodexContext": "ccx.codex.types",
    "CodexControlResult": "ccx.codex.types",
    "CodexReport": "ccx.codex.types",
    "CodexReconcileResult": "ccx.codex.types",
    "CodexResumeResult": "ccx.codex.types",
    "CodexSessionInfo": "ccx.codex.types",
    "CodexTelemetryPage": "ccx.codex.types",
    "CodexTurnResult": "ccx.codex.types",
    "CodexUsage": "ccx.codex.types",
    "CodexWaitResult": "ccx.codex.types",
    "BudgetStopped": "ccx.errors",
    "CapabilityUnsupported": "ccx.errors",
    "CompactFailed": "ccx.errors",
    "CreatePartialFailure": "ccx.errors",
    "CompactIndeterminate": "ccx.errors",
    "CcxError": "ccx.errors",
    "CursorInvalidated": "ccx.errors",
    "DeliveryRejected": "ccx.errors",
    "InvalidRequest": "ccx.errors",
    "AmbiguousWorker": "ccx.errors",
    "OperationConflict": "ccx.errors",
    "OperationTimeout": "ccx.errors",
    "ProviderProtocolError": "ccx.errors",
    "PayloadTooLarge": "ccx.errors",
    "SessionNotFound": "ccx.errors",
    "SessionUnavailable": "ccx.errors",
    "SessionWaiting": "ccx.errors",
    "SpawnFailed": "ccx.errors",
    "SteerIndeterminate": "ccx.errors",
    "SendIndeterminate": "ccx.errors",
    "TurnIncomplete": "ccx.errors",
    "WorkerApiError": "ccx.errors",
    "WorkerApiPermanent": "ccx.errors",
    "WorkerApiTransient": "ccx.errors",
    "WorkerRateLimited": "ccx.errors",
    "ControllerError": "ccx.errors",
    "ControllerLaunchRequired": "ccx.errors",
    "ControllerOperationIndeterminate": "ccx.errors",
    "ControllerReplayMismatch": "ccx.errors",
    "ControllerLiveStateLost": "ccx.errors",
    "ClaudeContext": "ccx.types",
    "ClaudeTask": "ccx.types",
    "CompactOperationResult": "ccx.types",
    "CompactResult": "ccx.types",
    "Event": "ccx.types",
    "ModelCatalog": "ccx.types",
    "ModelInfo": "ccx.types",
    "PendingInput": "ccx.types",
    "Question": "ccx.types",
    "Report": "ccx.types",
    "SemanticDeliveryResult": "ccx.types",
    "SendResult": "ccx.types",
    "SessionInfo": "ccx.types",
    "SessionStatus": "ccx.types",
    "SteerResult": "ccx.types",
    "Usage": "ccx.types",
    "WaitResult": "ccx.types",
    "SteerJournalBusy": "ccx.ops.steer_ops",
    "WorkerClient": "ccx.workers",
    "evaluate_quota": "ccx.workers",
    "new_worker_id": "ccx.ops.creation",
    "resolve_worker": "ccx.store.discovery",
    "ParentNotificationClient": "ccx.notify.client",
    "ControllerInput": "ccx.controllers.controller",
    "Task": "ccx.controllers.controller",
    "TaskFuture": "ccx.controllers.controller",
    "TaskOutput": "ccx.controllers.controller",
    "controller": "ccx.controllers.controller",
    "current": "ccx.controllers.controller",
    "task": "ccx.controllers.controller",
    "task_output": "ccx.controllers.controller",
}

if TYPE_CHECKING:
    from .client import CcxClient
    from ccx.codex.client import CodexClient
    from ccx.agy.client import AgyClient
    from ccx.codex.types import (
        CodexApprovalResult,
        CodexCompactResult,
        CodexContext,
        CodexControlResult,
        CodexReport,
        CodexReconcileResult,
        CodexResumeResult,
        CodexSessionInfo,
        CodexTelemetryPage,
        CodexTurnResult,
        CodexUsage,
        CodexWaitResult,
    )
    from .errors import (
        BudgetStopped,
        CapabilityUnsupported,
        CompactFailed,
        CreatePartialFailure,
        CompactIndeterminate,
        CcxError,
        CursorInvalidated,
        DeliveryRejected,
        InvalidRequest,
        AmbiguousWorker,
        OperationConflict,
        OperationTimeout,
        ProviderProtocolError,
        PayloadTooLarge,
        SessionNotFound,
        SessionUnavailable,
        SessionWaiting,
        SpawnFailed,
        SteerIndeterminate,
        SendIndeterminate,
        TurnIncomplete,
        WorkerApiError,
        WorkerApiPermanent,
        WorkerApiTransient,
        WorkerRateLimited,
        ControllerError,
        ControllerLaunchRequired,
        ControllerOperationIndeterminate,
        ControllerReplayMismatch,
        ControllerLiveStateLost,
    )
    from .types import (
        ClaudeContext,
        ClaudeTask,
        CompactOperationResult,
        CompactResult,
        Event,
        ModelCatalog,
        ModelInfo,
        PendingInput,
        Question,
        Report,
        SemanticDeliveryResult,
        SendResult,
        SessionInfo,
        SessionStatus,
        SteerResult,
        Usage,
        WaitResult,
    )
    from ccx.ops.steer_ops import SteerJournalBusy
    from .workers import WorkerClient, evaluate_quota
    from ccx.ops.creation import new_worker_id
    from ccx.store.discovery import resolve_worker
    from ccx.notify.client import ParentNotificationClient
    from ccx.controllers.controller import (
        ControllerInput,
        Task,
        TaskFuture,
        TaskOutput,
        controller,
        current,
        task,
        task_output,
    )


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        # `import ccx; ccx.errors.X` worked when this file imported the
        # submodules eagerly; keep any submodule reachable that way.
        try:
            return importlib.import_module(f"{__name__}.{name}")
        except ModuleNotFoundError as exc:
            if exc.name != f"{__name__}.{name}":
                raise
        raise AttributeError(f"module 'ccx' has no attribute {name!r}") from None
    value = getattr(importlib.import_module(module), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_LAZY))


__all__ = [
    "CcxClient",
    "CodexClient",
    "AgyClient",
    "WorkerClient",
    "new_worker_id",
    "resolve_worker",
    "CreatePartialFailure",
    "ParentNotificationClient",
    "evaluate_quota",
    "controller",
    "task",
    "current",
    "task_output",
    "Task",
    "TaskFuture",
    "TaskOutput",
    "ControllerInput",
    # errors
    "CcxError",
    "CursorInvalidated",
    "InvalidRequest",
    "AmbiguousWorker",
    "OperationConflict",
    "OperationTimeout",
    "ProviderProtocolError",
    "CapabilityUnsupported",
    "CompactIndeterminate",
    "SessionNotFound",
    "PayloadTooLarge",
    "SessionUnavailable",
    "SpawnFailed",
    "SessionWaiting",
    "DeliveryRejected",
    "SteerIndeterminate",
    "SteerJournalBusy",
    "SendIndeterminate",
    "TurnIncomplete",
    "CompactFailed",
    "BudgetStopped",
    "WorkerApiError",
    "WorkerApiPermanent",
    "WorkerApiTransient",
    "WorkerRateLimited",
    "ControllerError",
    "ControllerLaunchRequired",
    "ControllerOperationIndeterminate",
    "ControllerReplayMismatch",
    "ControllerLiveStateLost",
    # types
    "SessionInfo",
    "ClaudeContext",
    "ClaudeTask",
    "SessionStatus",
    "PendingInput",
    "Question",
    "Report",
    "SemanticDeliveryResult",
    "SendResult",
    "SteerResult",
    "CompactResult",
    "CompactOperationResult",
    "WaitResult",
    "Event",
    "ModelCatalog",
    "ModelInfo",
    "Usage",
    # Codex types
    "CodexSessionInfo",
    "CodexResumeResult",
    "CodexTelemetryPage",
    "CodexTurnResult",
    "CodexReconcileResult",
    "CodexControlResult",
    "CodexWaitResult",
    "CodexReport",
    "CodexApprovalResult",
    "CodexCompactResult",
    "CodexContext",
    "CodexUsage",
]
