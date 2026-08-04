"""The FlowForge plugin protocol: message envelopes, RPC methods, notifications.

This is the wire contract every FlowForge host and plugin speaks over its
transport (stdio, TCP, or Unix socket). A message is a JSON object on a line
(newline-delimited); the JSON Schema documents in
:mod:`flowforge_contracts.schemas` describe each shape.

Principles:

* **Versioned** — every session starts with an ``initialize`` handshake. A
  plugin that cannot satisfy the host's version rejects the handshake.
* **Envelope-based** — every message is a JSON-RPC request, notification, or
  response. Host-initiated requests carry a single string ``id``.
* **Asynchronous by default** — ``execute`` returns an ``execution_id``; a
  plugin may complete synchronously via ``sync: true`` in the result.
* **Bounded** — message bodies are capped at
  :data:`MAX_MESSAGE_SIZE_BYTES`; oversized messages are dropped rather than
  crashing the session.

The dataclasses here mirror the schemas and are what the reference (Python)
implementation actually builds and parses.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum
from typing import TYPE_CHECKING

from flowforge_contracts._wire import (
    as_int,
    as_mapping,
    as_sequence,
    as_str,
    freeze_mapping,
    intenum_from_wire,
    strenum_from_wire,
    to_wire,
)

if TYPE_CHECKING:
    from flowforge_contracts.artifact import Artifact
    from flowforge_contracts.capability import CapabilityManifest

#: Version of the plugin protocol this package implements.
PROTOCOL_VERSION = "1.0"

#: Largest newline-delimited JSON message a session may carry, in bytes.
MAX_MESSAGE_SIZE_BYTES = 10 * 1024 * 1024

#: Notification emitted when a message is dropped for exceeding the size limit.
MESSAGE_TOO_LARGE = "message_too_large"

#: Notification emitted for unrecognized messages.
UNKNOWN_MESSAGE = "unknown_message"

#: Guard value meaning "no execution id".
NO_EXECUTION_ID = ""

#: Reserved JSON-RPC error codes.
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
SERVER_ERROR_BASE = -32000


class ProtocolErrorCode(IntEnum):
    """Stable error codes for the execution and validation paths."""

    #: A plugin or host did not conform to a contract.
    CONTRACT_VIOLATION = -32099
    #: The requested capability or node type is not implemented.
    CAPABILITY_NOT_FOUND = -32098
    #: The execution was cancelled by the host.
    CANCELLED = -32097
    #: The plugin exceeded a host-configured deadline.
    TIMEOUT = -32096
    #: The plugin experienced an unexpected internal failure.
    INTERNAL = -32095
    #: The requested protocol version is not supported.
    UNSUPPORTED_VERSION = -32094


class ErrorCode(IntEnum):
    """Wire-level error codes used by :class:`ErrorResponse`."""

    PARSE = PARSE_ERROR
    INVALID_REQUEST = INVALID_REQUEST
    METHOD_NOT_FOUND = METHOD_NOT_FOUND
    INVALID_PARAMS = INVALID_PARAMS
    INTERNAL = INTERNAL_ERROR
    CONTRACT_VIOLATION = ProtocolErrorCode.CONTRACT_VIOLATION.value
    CAPABILITY_NOT_FOUND = ProtocolErrorCode.CAPABILITY_NOT_FOUND.value
    CANCELLED = ProtocolErrorCode.CANCELLED.value
    TIMEOUT = ProtocolErrorCode.TIMEOUT.value
    UNSUPPORTED_VERSION = ProtocolErrorCode.UNSUPPORTED_VERSION.value


class RpcMethod(StrEnum):
    """Host-initiated RPC methods supported by the protocol.

    The string value is the public contract; never rename a member.
    """

    INITIALIZE = "initialize"
    EXECUTE = "execute"
    VALIDATE = "validate"
    CANCEL = "cancel"
    HEARTBEAT = "heartbeat"
    SHUTDOWN = "shutdown"


class NotificationType(StrEnum):
    """Plugin-initiated notifications pushed to the host.

    The string value is the public contract; never rename a member.
    """

    PROGRESS = "progress"
    LOG = "log"
    EVENT = "event"
    COMPLETION = "completion"
    METRICS = "metrics"
    MESSAGE_TOO_LARGE = MESSAGE_TOO_LARGE
    UNKNOWN_MESSAGE = UNKNOWN_MESSAGE


class ExecutionStatus(StrEnum):
    """Running and terminal states of an execution from the host's view."""

    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class ProtocolCapabilities:
    """Negotiated capability set between host and plugin during handshake."""

    protocol_version: str = PROTOCOL_VERSION
    features: tuple[str, ...] = ()
    max_message_size_bytes: int = MAX_MESSAGE_SIZE_BYTES

    def __post_init__(self) -> None:
        if not self.protocol_version.strip():
            raise ValueError("protocol_version must not be blank")
        if self.max_message_size_bytes < 1024:
            raise ValueError(
                f"max_message_size_bytes must be >= 1024, got {self.max_message_size_bytes}"
            )
        object.__setattr__(self, "features", tuple(self.features))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {
            "protocol_version": self.protocol_version,
            "features": list(self.features),
            "max_message_size_bytes": self.max_message_size_bytes,
        }

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ProtocolCapabilities:
        """Build capabilities from their JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        features = as_sequence(mapping.get("features"), field="features", default=()) or ()
        return cls(
            protocol_version=as_str(mapping.get("protocol_version"), field="protocol_version")
            or PROTOCOL_VERSION,
            features=tuple(str(feature) for feature in features),
            max_message_size_bytes=as_int(
                mapping.get("max_message_size_bytes"),
                field="max_message_size_bytes",
                default=MAX_MESSAGE_SIZE_BYTES,
            )
            or MAX_MESSAGE_SIZE_BYTES,
        )


@dataclass(frozen=True, slots=True)
class HandshakeResult:
    """The outcome of an ``initialize`` exchange."""

    capabilities: ProtocolCapabilities | None = None
    manifest: CapabilityManifest | None = None
    error: str | None = None

    @property
    def ok(self) -> bool:
        """Whether the handshake succeeded."""
        return self.capabilities is not None and self.manifest is not None

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = {}
        if self.capabilities is not None:
            data["capabilities"] = self.capabilities.to_mapping()
        if self.manifest is not None:
            data["manifest"] = self.manifest.to_mapping()
        if self.error is not None:
            data["error"] = self.error
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> HandshakeResult:
        """Build a handshake result from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        from flowforge_contracts.capability import CapabilityManifest

        capabilities_raw = as_mapping(mapping.get("capabilities"), field="capabilities")
        manifest_raw = as_mapping(mapping.get("manifest"), field="manifest")
        capabilities = (
            ProtocolCapabilities.from_mapping(capabilities_raw)
            if capabilities_raw is not None
            else None
        )
        manifest = (
            CapabilityManifest.from_mapping(manifest_raw) if manifest_raw is not None else None
        )
        return cls(
            capabilities=capabilities,
            manifest=manifest,
            error=as_str(mapping.get("error"), field="error"),
        )


@dataclass(frozen=True, slots=True)
class CapabilityDescriptor:
    """A lightweight capability identity returned by the discovery API."""

    name: str
    implementation: str = ""

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("name must not be blank")

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"name": self.name, "implementation": self.implementation}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> CapabilityDescriptor:
        """Build a descriptor from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(
            name=as_str(mapping.get("name"), field="name") or "",
            implementation=as_str(mapping.get("implementation"), field="implementation") or "",
        )


@dataclass(frozen=True, slots=True)
class ExecuteRequest:
    """A request to run a capability node."""

    node_type: str
    inputs: Mapping[str, object] = field(default_factory=dict)
    execution_id: str = NO_EXECUTION_ID
    config: Mapping[str, object] = field(default_factory=dict)
    credentials: Mapping[str, object] = field(default_factory=dict)
    request_timeout: float | None = None
    trace_id: str | None = None

    def __post_init__(self) -> None:
        if not self.node_type.strip():
            raise ValueError("node_type must not be blank")
        if self.request_timeout is not None and self.request_timeout <= 0:
            raise ValueError(f"request_timeout must be positive, got {self.request_timeout}")
        object.__setattr__(self, "inputs", freeze_mapping(self.inputs))
        object.__setattr__(self, "config", freeze_mapping(self.config))
        object.__setattr__(self, "credentials", freeze_mapping(self.credentials))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = {
            "node_type": self.node_type,
            "inputs": to_wire(self.inputs),
            "config": to_wire(self.config),
            "credentials": to_wire(self.credentials),
        }
        if self.execution_id:
            data["execution_id"] = self.execution_id
        if self.request_timeout is not None:
            data["request_timeout"] = self.request_timeout
        if self.trace_id is not None:
            data["trace_id"] = self.trace_id
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ExecuteRequest:
        """Build a request from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        timeout = mapping.get("request_timeout")
        if timeout is not None and (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
        ):
            raise ValueError(f"request_timeout must be a number, got {type(timeout).__name__}")
        return cls(
            node_type=as_str(mapping.get("node_type"), field="node_type") or "",
            inputs=as_mapping(mapping.get("inputs"), field="inputs") or {},
            execution_id=as_str(mapping.get("execution_id"), field="execution_id")
            or NO_EXECUTION_ID,
            config=as_mapping(mapping.get("config"), field="config") or {},
            credentials=as_mapping(mapping.get("credentials"), field="credentials") or {},
            request_timeout=None if timeout is None else float(timeout),
            trace_id=as_str(mapping.get("trace_id"), field="trace_id"),
        )


@dataclass(frozen=True, slots=True)
class ExecuteResult:
    """The result of an execution request."""

    execution_id: str
    status: ExecutionStatus = ExecutionStatus.COMPLETED
    sync: bool = False
    outputs: Mapping[str, object] = field(default_factory=dict)
    artifacts: tuple[Artifact, ...] = ()
    error_code: ErrorCode | None = None
    error: str | None = None
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.execution_id.strip():
            raise ValueError("execution_id must not be blank")
        object.__setattr__(self, "outputs", freeze_mapping(self.outputs))
        object.__setattr__(self, "artifacts", tuple(self.artifacts))
        object.__setattr__(self, "extra", freeze_mapping(self.extra))

    @property
    def ok(self) -> bool:
        """Whether the execution completed successfully."""
        return self.status is ExecutionStatus.COMPLETED and self.error_code is None

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = dict(self.extra)
        data.update(
            {
                "execution_id": self.execution_id,
                "status": self.status.value,
                "sync": self.sync,
                "outputs": to_wire(self.outputs),
            }
        )
        if self.artifacts:
            data["artifacts"] = [artifact.to_mapping() for artifact in self.artifacts]
        if self.error_code is not None:
            data["error_code"] = self.error_code.value
        if self.error is not None:
            data["error"] = self.error
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ExecuteResult:
        """Build a result from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        from flowforge_contracts.artifact import Artifact

        raw = dict(mapping)
        known = {
            "execution_id",
            "status",
            "sync",
            "outputs",
            "artifacts",
            "error_code",
            "error",
        }
        extra = {key: value for key, value in raw.items() if key not in known}
        sync = raw.get("sync")
        if sync is not None and not isinstance(sync, bool):
            raise ValueError(f"sync must be a boolean, got {type(sync).__name__}")
        artifacts: list[Artifact] = []
        for item in as_sequence(raw.get("artifacts"), field="artifacts", default=()) or ():
            item_mapping = as_mapping(item, field="artifacts")
            if item_mapping is None:
                raise ValueError("artifacts must be an array of objects")
            artifacts.append(Artifact.from_mapping(item_mapping))
        error_code = raw.get("error_code")
        error_code_enum = None if error_code is None else intenum_from_wire(ErrorCode, error_code)
        return cls(
            execution_id=as_str(raw.get("execution_id"), field="execution_id") or "",
            status=strenum_from_wire(
                ExecutionStatus, raw.get("status", ExecutionStatus.COMPLETED.value)
            ),
            sync=bool(sync),
            outputs=as_mapping(raw.get("outputs"), field="outputs") or {},
            artifacts=tuple(artifacts),
            error_code=error_code_enum,
            error=as_str(raw.get("error"), field="error"),
            extra=extra,
        )


def _status_from_wire(value: object) -> ExecutionStatus:
    """Coerce a raw ``status`` value to an :class:`ExecutionStatus` member."""
    return strenum_from_wire(ExecutionStatus, value)


@dataclass(frozen=True, slots=True)
class CancelRequest:
    """A request to cancel a running execution."""

    execution_id: str

    def __post_init__(self) -> None:
        if not self.execution_id.strip():
            raise ValueError("execution_id must not be blank")

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"execution_id": self.execution_id}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> CancelRequest:
        """Build a request from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(execution_id=as_str(mapping.get("execution_id"), field="execution_id") or "")


@dataclass(frozen=True, slots=True)
class CancelResult:
    """The result of a cancel request."""

    execution_id: str
    status: ExecutionStatus = ExecutionStatus.CANCELLED

    def __post_init__(self) -> None:
        if not self.execution_id.strip():
            raise ValueError("execution_id must not be blank")

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"execution_id": self.execution_id, "status": self.status.value}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> CancelResult:
        """Build a result from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(
            execution_id=as_str(mapping.get("execution_id"), field="execution_id") or "",
            status=_status_from_wire(mapping.get("status", ExecutionStatus.CANCELLED.value)),
        )


@dataclass(frozen=True, slots=True)
class ValidateRequest:
    """A request to validate inputs and configuration for a node type."""

    node_type: str
    inputs: Mapping[str, object] = field(default_factory=dict)
    config: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.node_type.strip():
            raise ValueError("node_type must not be blank")
        object.__setattr__(self, "inputs", freeze_mapping(self.inputs))
        object.__setattr__(self, "config", freeze_mapping(self.config))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {
            "node_type": self.node_type,
            "inputs": to_wire(self.inputs),
            "config": to_wire(self.config),
        }

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ValidateRequest:
        """Build a request from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(
            node_type=as_str(mapping.get("node_type"), field="node_type") or "",
            inputs=as_mapping(mapping.get("inputs"), field="inputs") or {},
            config=as_mapping(mapping.get("config"), field="config") or {},
        )


@dataclass(frozen=True, slots=True)
class ValidateResult:
    """The outcome of a validation request."""

    node_type: str
    valid: bool = True
    errors: tuple[dict[str, object], ...] = ()

    def __post_init__(self) -> None:
        if not self.node_type.strip():
            raise ValueError("node_type must not be blank")
        object.__setattr__(self, "errors", tuple(dict(error) for error in self.errors))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"node_type": self.node_type, "valid": self.valid, "errors": list(self.errors)}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ValidateResult:
        """Build a result from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        valid = mapping.get("valid")
        if valid is not None and not isinstance(valid, bool):
            raise ValueError(f"valid must be a boolean, got {type(valid).__name__}")
        errors: list[dict[str, object]] = []
        for item in as_sequence(mapping.get("errors"), field="errors", default=()) or ():
            item_mapping = as_mapping(item, field="errors")
            if item_mapping is None:
                raise ValueError("errors must be an array of objects")
            errors.append(dict(item_mapping))
        return cls(
            node_type=as_str(mapping.get("node_type"), field="node_type") or "",
            valid=bool(valid),
            errors=tuple(errors),
        )


@dataclass(frozen=True, slots=True)
class Heartbeat:
    """A periodic liveness signal exchanged between host and plugin."""

    timestamp: float
    payload: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.timestamp <= 0:
            raise ValueError(f"timestamp must be positive, got {self.timestamp}")
        object.__setattr__(self, "payload", freeze_mapping(self.payload))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = {"timestamp": self.timestamp}
        if self.payload:
            data["payload"] = to_wire(self.payload)
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> Heartbeat:
        """Build a heartbeat from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        timestamp = mapping.get("timestamp")
        if (
            timestamp is None
            or isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
        ):
            raise ValueError(f"timestamp must be a number, got {type(timestamp).__name__}")
        return cls(
            timestamp=float(timestamp),
            payload=as_mapping(mapping.get("payload"), field="payload") or {},
        )


@dataclass(frozen=True, slots=True)
class ErrorResponse:
    """An error in response to a request."""

    id: str
    code: ErrorCode
    message: str
    data: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.message.strip():
            raise ValueError("message must not be blank")
        object.__setattr__(self, "data", freeze_mapping(self.data))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = {
            "id": self.id,
            "error": {"code": self.code.value, "message": self.message},
        }
        if self.data:
            error = data["error"]
            assert isinstance(error, dict)
            error["data"] = to_wire(self.data)
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> ErrorResponse:
        """Build a response from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        error = mapping.get("error")
        if not isinstance(error, Mapping):
            raise ValueError(f"error must be an object, got {type(error).__name__}")
        return cls(
            id=as_str(mapping.get("id"), field="id") or "",
            code=intenum_from_wire(ErrorCode, error.get("code")),
            message=as_str(error.get("message"), field="message") or "",
            data=as_mapping(error.get("data"), field="data") or {},
        )


@dataclass(frozen=True, slots=True)
class JsonRpcRequest:
    """A host-initiated request that expects a response."""

    method: RpcMethod
    id: str
    params: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("id must not be blank")
        object.__setattr__(self, "params", freeze_mapping(self.params))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"method": self.method.value, "id": self.id, "params": to_wire(self.params)}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> JsonRpcRequest:
        """Build a request from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(
            method=strenum_from_wire(RpcMethod, mapping.get("method")),
            id=as_str(mapping.get("id"), field="id") or "",
            params=as_mapping(mapping.get("params"), field="params") or {},
        )


@dataclass(frozen=True, slots=True)
class JsonRpcNotification:
    """A plugin-initiated message with no response expected."""

    type: NotificationType
    params: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "params", freeze_mapping(self.params))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {"type": self.type.value, "params": to_wire(self.params)}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> JsonRpcNotification:
        """Build a notification from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        return cls(
            type=strenum_from_wire(NotificationType, mapping.get("type")),
            params=as_mapping(mapping.get("params"), field="params") or {},
        )


@dataclass(frozen=True, slots=True)
class JsonRpcResponse:
    """A response to a host request, carrying a result or an error.

    Exactly one of ``result`` and ``error`` may be set.
    """

    id: str
    result: object = None
    error: ErrorResponse | None = None

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("id must not be blank")
        if self.error is not None and self.result is not None:
            raise ValueError("result and error are mutually exclusive")

    @property
    def ok(self) -> bool:
        """Whether the response carries a result rather than an error."""
        return self.error is None

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        if self.error is not None:
            return self.error.to_mapping()
        return {"id": self.id, "result": to_wire(self.result)}

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> JsonRpcResponse:
        """Build a response from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        id_value = as_str(mapping.get("id"), field="id") or ""
        if "error" in mapping:
            return cls(id=id_value, result=None, error=ErrorResponse.from_mapping(mapping))
        return cls(id=id_value, result=mapping.get("result"))
