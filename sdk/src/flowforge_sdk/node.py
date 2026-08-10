"""Node authoring primitives for FlowOS plugins.

Third-party plugins subclass :class:`BaseNode`, declare a :class:`NodeManifest`,
and are executed with a :class:`NodeContext`, returning a :class:`NodeResult`.
This module is the entire public surface of the SDK and has zero dependencies.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from uuid import UUID


def _as_str(value: object, *, field: str) -> str | None:
    """Coerce ``value`` to a string, or return ``None`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a string.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string, got {type(value).__name__}")
    return value


def _as_sequence(value: object, *, field: str) -> tuple[object, ...] | None:
    """Coerce ``value`` to a tuple, or return ``None`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a sequence of items.
    """
    if value is None:
        return None
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise ValueError(f"{field} must be an array, got {type(value).__name__}")
    return tuple(value)


def _as_mapping(value: object, *, field: str) -> Mapping[str, object] | None:
    """Coerce ``value`` to a string-keyed mapping, or ``None`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a mapping.
    """
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError(f"{field} must be an object, got {type(value).__name__}")
    return {str(key): item for key, item in value.items()}


class NodeOutcome(StrEnum):
    """Terminal outcome of a single node run."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class CredentialRequirementSpec:
    """A credential requirement a node declares in its manifest.

    The resolved secret is delivered to the node in
    :attr:`NodeContext.credentials` under this requirement's ``name``.
    ``scopes`` limits which fields of the stored credential the node may read;
    empty means the full credential payload.

    Attributes:
        name: Local handle the node uses to address the credential (for
            example ``"notifly.api_key"``).
        credential_type: Kind of credential (``"api_key"``, ``"bearer"``,
            ``"basic"``, or a plugin-defined type).
        purpose: Human-readable explanation of why the credential is needed.
        scopes: Subset of the credential's fields the node may read; empty
            means the full credential payload.
        optional: Whether the node can still run without this credential.
    """

    name: str
    credential_type: str = "api_key"
    purpose: str = ""
    scopes: tuple[str, ...] = ()
    optional: bool = False

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("credential requirement name must not be blank")
        if not self.credential_type.strip():
            raise ValueError("credential_type must not be blank")
        object.__setattr__(self, "scopes", tuple(self.scopes))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {
            "name": self.name,
            "credential_type": self.credential_type,
            "purpose": self.purpose,
            "scopes": list(self.scopes),
            "optional": self.optional,
        }

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> CredentialRequirementSpec:
        """Build a requirement from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        scopes = _as_sequence(mapping.get("scopes"), field="scopes") or ()
        optional = mapping.get("optional")
        if optional is not None and not isinstance(optional, bool):
            raise ValueError(f"optional must be a boolean, got {type(optional).__name__}")
        return cls(
            name=_as_str(mapping.get("name"), field="name") or "",
            credential_type=_as_str(mapping.get("credential_type"), field="credential_type")
            or "api_key",
            purpose=_as_str(mapping.get("purpose"), field="purpose") or "",
            scopes=tuple(str(scope) for scope in scopes),
            optional=bool(optional),
        )


@dataclass(frozen=True, slots=True)
class NodeManifest:
    """Static metadata describing a node type.

    The manifest is used by the UI and the registry; it is also the contract
    plugin authors fill in so the core knows how to present and dispatch the
    node.

    Attributes:
        node_type: Globally unique node type key (for example
            ``"core.noop"``). Resolved by the core registry at runtime.
        display_name: Human-readable name shown in the editor.
        description: Short explanation of what the node does.
        category: Grouping used in the editor palette (for example ``"core"``).
        icon: Optional icon identifier for the editor palette.
        version: Semver-ish string of this node's implementation version.
        input_keys: Names of inputs this node consumes, if enumerated.
        output_keys: Names of outputs this node produces, if enumerated.
        config_schema: JSON-schema-like mapping describing the accepted
            configuration fields.
        required_credentials: Credentials the node needs at run time; their
            resolved values are delivered through :attr:`NodeContext.credentials`.
    """

    node_type: str
    display_name: str
    description: str = ""
    category: str = "core"
    icon: str = ""
    version: str = "1.0.0"
    input_keys: tuple[str, ...] = ()
    output_keys: tuple[str, ...] = ()
    config_schema: Mapping[str, object] = field(default_factory=dict)
    required_credentials: tuple[CredentialRequirementSpec, ...] = ()

    def __post_init__(self) -> None:
        if not self.node_type.strip():
            raise ValueError("node_type must not be blank")
        if not self.display_name.strip():
            raise ValueError("display_name must not be blank")
        object.__setattr__(self, "input_keys", tuple(self.input_keys))
        object.__setattr__(self, "output_keys", tuple(self.output_keys))
        object.__setattr__(self, "config_schema", dict(self.config_schema))
        requirements = tuple(self.required_credentials)
        if any(not isinstance(item, CredentialRequirementSpec) for item in requirements):
            raise ValueError("required_credentials must contain CredentialRequirementSpec items")
        object.__setattr__(self, "required_credentials", requirements)

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        return {
            "node_type": self.node_type,
            "display_name": self.display_name,
            "description": self.description,
            "category": self.category,
            "icon": self.icon,
            "version": self.version,
            "input_keys": list(self.input_keys),
            "output_keys": list(self.output_keys),
            "config_schema": dict(self.config_schema),
            "required_credentials": [
                requirement.to_mapping() for requirement in self.required_credentials
            ],
        }

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> NodeManifest:
        """Build a manifest from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or ``node_type``/
                ``display_name`` are blank.
        """
        required_credentials = tuple(
            CredentialRequirementSpec.from_mapping(
                _as_mapping(item, field="required_credentials item") or {}
            )
            for item in (
                _as_sequence(mapping.get("required_credentials"), field="required_credentials")
                or ()
            )
        )
        return cls(
            node_type=_as_str(mapping.get("node_type"), field="node_type") or "",
            display_name=_as_str(mapping.get("display_name"), field="display_name") or "",
            description=_as_str(mapping.get("description"), field="description") or "",
            category=_as_str(mapping.get("category"), field="category") or "core",
            icon=_as_str(mapping.get("icon"), field="icon") or "",
            version=_as_str(mapping.get("version"), field="version") or "1.0.0",
            input_keys=tuple(
                str(key)
                for key in (_as_sequence(mapping.get("input_keys"), field="input_keys") or ())
            ),
            output_keys=tuple(
                str(key)
                for key in (_as_sequence(mapping.get("output_keys"), field="output_keys") or ())
            ),
            config_schema=dict(
                _as_mapping(mapping.get("config_schema"), field="config_schema") or {}
            ),
            required_credentials=required_credentials,
        )


@dataclass(frozen=True, slots=True)
class NodeResult:
    """Outcome of a node run.

    A result is either a success carrying ``outputs`` or a failure carrying an
    ``error`` message. Use the :meth:`success` and :meth:`failure` factories.
    """

    outputs: Mapping[str, object] = field(default_factory=dict)
    error: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "outputs", MappingProxyType(dict(self.outputs)))

    @classmethod
    def success(cls, outputs: Mapping[str, object] | None = None) -> NodeResult:
        """Build a successful result with the given outputs."""
        return cls(outputs=outputs or {})

    @classmethod
    def failure(cls, error: str) -> NodeResult:
        """Build a failed result with the given error message."""
        return cls(error=error)

    @property
    def succeeded(self) -> bool:
        """Return ``True`` when the node completed without an error."""
        return self.error is None


@dataclass(frozen=True, slots=True)
class NodeContext:
    """Everything a node needs to execute a single attempt.

    Nodes are stateless: all input arrives through this value object, and the
    core reconstructs it for every attempt.

    Attributes:
        workflow_id: Identifier of the running workflow.
        execution_id: Identifier of this execution run.
        node_id: Identifier of this node within the workflow.
        node_name: Human-readable name of this node.
        attempt: One-based attempt number; ``1`` is the first run.
        config: Node configuration from the workflow definition.
        inputs: Resolved inputs delivered through incoming edges, keyed by the
            source node id.
        workflow_inputs: The payload the workflow was executed with; exposed
            to nodes so they can react to run-specific data.
        credentials: Resolved secrets the node declared in its manifest's
            ``required_credentials``, keyed by requirement name. Values are
            scoped to the fields the node may read and are never persisted to
            checkpoints or audit records; an empty mapping means the node needs
            no credentials.
    """

    workflow_id: UUID
    execution_id: UUID
    node_id: str
    node_name: str
    attempt: int
    config: Mapping[str, object] = field(default_factory=dict)
    inputs: Mapping[str, object] = field(default_factory=dict)
    workflow_inputs: Mapping[str, object] = field(default_factory=dict)
    credentials: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValueError(f"attempt must be >= 1, got {self.attempt}")
        object.__setattr__(self, "config", MappingProxyType(dict(self.config)))
        object.__setattr__(self, "inputs", MappingProxyType(dict(self.inputs)))
        object.__setattr__(self, "workflow_inputs", MappingProxyType(dict(self.workflow_inputs)))
        object.__setattr__(self, "credentials", MappingProxyType(dict(self.credentials)))


class BaseNode(ABC):
    """Abstract base class every FlowOS node implements.

    Subclasses must declare a ``manifest`` class attribute and implement
    :meth:`run`. Instances are stateless and short-lived: the core creates a
    fresh instance per attempt.
    """

    manifest: ClassVar[NodeManifest]

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        manifest = cls.__dict__.get("manifest")
        if not isinstance(manifest, NodeManifest):
            raise TypeError(f"{cls.__name__} must define a NodeManifest class attribute")

    @abstractmethod
    async def run(self, context: NodeContext) -> NodeResult:
        """Execute this node for a single attempt.

        Args:
            context: Resolved inputs and configuration for this attempt.

        Returns:
            A :class:`NodeResult` describing the outcome.
        """
