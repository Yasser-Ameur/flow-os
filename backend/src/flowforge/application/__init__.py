"""FlowOS application services.

Contains use-case orchestration: expression evaluation, workflow compilation,
execution planning, credential resolution, contract validation, plugin
lifecycle management, and the internal event bus. Depends only on the domain
layer and the standard library; never imports infrastructure.
"""

from __future__ import annotations

from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthenticationError, AuthService
from flowforge.application.compiler import (
    CompiledEdge,
    CompiledExecutionPlan,
    CompiledNode,
    compile_workflow,
)
from flowforge.application.contracts import (
    ContractError,
    ContractViolation,
    ManifestValidationError,
    manifest_to_identity,
    validate_manifest,
)
from flowforge.application.credentials import (
    CredentialResolutionError,
    credential_reference,
    resolve_credentials,
    resolve_credentials_for_config,
)
from flowforge.application.events import EventBus, ExecutionEvent
from flowforge.application.executor import WorkflowExecutor
from flowforge.application.expressions import (
    ExpressionError,
    evaluate,
    interpolate,
    satisfies,
)
from flowforge.application.lifecycle import (
    LifecycleError,
    PluginLifecycleService,
    PluginRecord,
)
from flowforge.application.scheduler import Scheduler

__all__ = [
    "AuditService",
    "AuthService",
    "AuthenticationError",
    "CompiledEdge",
    "CompiledExecutionPlan",
    "CompiledNode",
    "ContractError",
    "ContractViolation",
    "CredentialResolutionError",
    "EventBus",
    "ExecutionEvent",
    "ExpressionError",
    "LifecycleError",
    "ManifestValidationError",
    "PluginLifecycleService",
    "PluginRecord",
    "Scheduler",
    "WorkflowExecutor",
    "compile_workflow",
    "credential_reference",
    "evaluate",
    "interpolate",
    "manifest_to_identity",
    "resolve_credentials",
    "resolve_credentials_for_config",
    "satisfies",
    "validate_manifest",
]
