"""Capability manifests and typed node contracts.

A :class:`CapabilityManifest` is the language-neutral self-description every
FlowOS plugin publishes: what the plugin is, which node types it exposes,
which credentials it needs, and how the runtime should host it. It is the
substrate future applications (MiniGoogle, Sage X3, Kaky AI, ...) publish
against so they become reusable platform capabilities instead of hardcoded
integrations.

Both :class:`CapabilityManifest` and :class:`NodeContract` are extensible:
their JSON representations are open (``additionalProperties: true``) and
unrecognized keys round-trip through ``extra``, so a newer plugin can publish
fields an older host does not know about yet without breaking discovery.

These types are pure data plus structural invariants. Behavior that consumes
them (JSON Schema validation, lifecycle orchestration, credential scoping)
belongs to the host's application layer, never here.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

from flowforge_contracts._wire import (
    as_int,
    as_mapping,
    as_sequence,
    as_str,
    freeze_mapping,
    strenum_from_wire,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge_sdk.node import NodeManifest

# Mirrors flowforge_contracts.protocol.PROTOCOL_VERSION. Kept as a literal to
# avoid an import cycle (protocol.py imports capability.py for the manifest
# type); a test pins the two to the same value.
DEFAULT_MIN_PROTOCOL_VERSION = "1.0"


class RuntimeKind(StrEnum):
    """How the host should run a plugin."""

    IN_PROCESS = "in_process"
    PROCESS = "process"
    REMOTE = "remote"


class PluginPermission(StrEnum):
    """What a plugin is allowed to reach, as opposed to what it provides.

    ``nodes`` answers "what can this plugin do for me". Permissions answer the
    separate question "what does it get to touch to do it" — and an operator
    reviewing a third-party package needs the second answer before installing.

    Kept deliberately small. This is a *declaration and review* surface, not a
    sandbox: FlowOS cannot stop a Python plugin from opening a socket, and
    pretending otherwise would be the false assurance this codebase avoids
    elsewhere. Exactly one permission is enforced today —
    :attr:`CREDENTIALS`, because the runtime is the one handing secrets over —
    and the plugin API reports the rest as declared-but-unenforced so nobody
    mistakes them for a boundary. A future sandboxed runtime can enforce more
    without changing this vocabulary.
    """

    NETWORK = "network"
    """Makes outbound network calls."""

    FILESYSTEM = "filesystem"
    """Reads or writes the local filesystem beyond its own package."""

    CREDENTIALS = "credentials"
    """Receives resolved credentials. **Enforced**: a plugin whose nodes
    declare ``required_credentials`` without this permission is refused at
    registration, so secrets are never handed to a package that did not ask
    for them in its manifest."""

    ENVIRONMENT = "environment"
    """Reads process environment variables."""

    SUBPROCESS = "subprocess"
    """Spawns further processes of its own."""


class NodeEffect(StrEnum):
    """What a node does to the outside world, and how it may be retried.

    Mirrors ``flowforge_sdk.NodeEffect`` on the wire. The host uses it to
    decide whether a node whose outcome was *lost* (plugin died, transport
    closed, request timed out) may be retried, or must be surfaced as unknown
    so a duplicate side effect is not created.

    ``UNSAFE`` is the default and the fallback for an unrecognized value, so a
    host can never assume repetition is safe for a node it does not understand.
    """

    PURE = "pure"
    READ_ONLY = "read_only"
    IDEMPOTENT = "idempotent"
    UNSAFE = "unsafe"

    @property
    def retry_safe_when_indeterminate(self) -> bool:
        """Whether a lost outcome may be retried without risking duplication."""
        return self is not NodeEffect.UNSAFE


def _permissions_from_wire(value: object) -> tuple[PluginPermission, ...]:
    """Parse declared permissions, dropping any this host does not know.

    Unknown permissions are *dropped rather than rejected*: a newer plugin may
    declare something this host has no concept of, and refusing to load it
    would break forward compatibility. Dropping is safe because an unknown
    permission grants nothing — the host only ever uses this list to decide
    what to *allow*, never what to forbid.
    """
    if value is None:
        return ()
    items = as_sequence(value, field="permissions", default=()) or ()
    parsed: list[PluginPermission] = []
    for item in items:
        if isinstance(item, PluginPermission):
            parsed.append(item)
            continue
        if not isinstance(item, str):
            raise ValueError(f"permissions entries must be strings, got {type(item).__name__}")
        try:
            parsed.append(PluginPermission(item))
        except ValueError:
            continue
    return tuple(dict.fromkeys(parsed))


def _effect_from_wire(value: object) -> NodeEffect:
    """Coerce a wire ``effect`` value, degrading unknown values to ``UNSAFE``."""
    if value is None:
        return NodeEffect.UNSAFE
    if isinstance(value, NodeEffect):
        return value
    if not isinstance(value, str):
        raise ValueError(f"effect must be a string, got {type(value).__name__}")
    try:
        return NodeEffect(value)
    except ValueError:
        return NodeEffect.UNSAFE


@dataclass(frozen=True, slots=True)
class CredentialRequirement:
    """A credential a node needs, declared in its contract.

    Attributes:
        name: Local handle the node uses to address the credential (for
            example ``"api_key"``).
        credential_type: Kind of credential (``"api_key"``, ``"bearer"``,
            ``"basic"``, or a plugin-defined type).
        purpose: Human-readable explanation of why the credential is needed.
        scopes: Subset of the credential's fields the node may read; empty
            means the full credential payload.
        optional: Whether the node can still run without this credential.
    """

    name: str
    credential_type: str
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
    def from_mapping(cls, mapping: Mapping[str, object]) -> CredentialRequirement:
        """Build a requirement from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type.
        """
        optional = mapping.get("optional")
        if optional is not None and not isinstance(optional, bool):
            raise ValueError(f"optional must be a boolean, got {type(optional).__name__}")
        scopes = as_sequence(mapping.get("scopes"), field="scopes", default=()) or ()
        return cls(
            name=as_str(mapping.get("name"), field="name") or "",
            credential_type=as_str(mapping.get("credential_type"), field="credential_type") or "",
            purpose=as_str(mapping.get("purpose"), field="purpose") or "",
            scopes=tuple(str(scope) for scope in scopes),
            optional=bool(optional),
        )


@dataclass(frozen=True, slots=True)
class NodeContract:
    """Strongly typed description of a node type a plugin exposes.

    ``NodeContract`` is a superset of the SDK's ``NodeManifest``: it adds JSON
    Schema ``input_schema``/``output_schema``/``config_schema``, defaults,
    examples, the capability it implements, and required credentials. Schema
    fields may be ``None`` — a node without schemas is untyped and behaves
    exactly like a legacy ``NodeManifest`` node.

    Attributes:
        node_type: Globally unique node type key (for example
            ``"mini.google.search"``).
        display_name: Human-readable name shown in the editor.
        schema_version: Version of the contract shape this node uses.
        description: Short explanation of what the node does.
        category: Grouping used in the editor palette.
        icon: Optional icon identifier for the editor palette.
        version: Semver-ish string of this node's implementation version.
        capability: Named capability this node exposes (for example
            ``"search"``), when applicable.
        input_schema: JSON Schema (draft 2020-12) for the node's inputs.
        output_schema: JSON Schema for the node's outputs.
        config_schema: JSON Schema for the accepted configuration fields.
        defaults: Default configuration values.
        examples: Example input payloads for documentation and testing.
        required_credentials: Credentials the node needs at run time.
        effect: What the node does to the outside world; governs whether the
            host may retry it when the outcome is indeterminate.
        extra: Forward-compat fields published by newer plugin versions.
    """

    node_type: str
    display_name: str
    schema_version: int = 1
    description: str = ""
    category: str = "core"
    icon: str = ""
    version: str = "1.0.0"
    capability: str | None = None
    input_schema: Mapping[str, object] | None = None
    output_schema: Mapping[str, object] | None = None
    config_schema: Mapping[str, object] | None = None
    defaults: Mapping[str, object] = field(default_factory=dict)
    examples: tuple[Mapping[str, object], ...] = ()
    required_credentials: tuple[CredentialRequirement, ...] = ()
    effect: NodeEffect = NodeEffect.UNSAFE
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.node_type.strip():
            raise ValueError("node_type must not be blank")
        if not self.display_name.strip():
            raise ValueError("display_name must not be blank")
        if not self.version.strip():
            raise ValueError("version must not be blank")
        if self.schema_version < 1:
            raise ValueError(f"schema_version must be >= 1, got {self.schema_version}")
        object.__setattr__(
            self,
            "input_schema",
            freeze_mapping(self.input_schema) if self.input_schema is not None else None,
        )
        object.__setattr__(
            self,
            "output_schema",
            freeze_mapping(self.output_schema) if self.output_schema is not None else None,
        )
        object.__setattr__(
            self,
            "config_schema",
            freeze_mapping(self.config_schema) if self.config_schema is not None else None,
        )
        object.__setattr__(self, "defaults", freeze_mapping(self.defaults))
        object.__setattr__(self, "examples", tuple(freeze_mapping(e) for e in self.examples))
        object.__setattr__(self, "extra", freeze_mapping(self.extra))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation.

        Unknown ``extra`` fields are merged into the output; known fields are
        authoritative and always win.
        """
        data: dict[str, object] = dict(self.extra)
        data.update(
            {
                "schema_version": self.schema_version,
                "node_type": self.node_type,
                "display_name": self.display_name,
                "description": self.description,
                "category": self.category,
                "icon": self.icon,
                "version": self.version,
                "defaults": dict(self.defaults),
                "examples": [dict(example) for example in self.examples],
                "required_credentials": [
                    credential.to_mapping() for credential in self.required_credentials
                ],
                "effect": self.effect.value,
            }
        )
        if self.capability is not None:
            data["capability"] = self.capability
        if self.input_schema is not None:
            data["input_schema"] = dict(self.input_schema)
        if self.output_schema is not None:
            data["output_schema"] = dict(self.output_schema)
        if self.config_schema is not None:
            data["config_schema"] = dict(self.config_schema)
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> NodeContract:
        """Build a contract from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or is structurally
                invalid.
        """
        raw = dict(mapping)
        known = {
            "node_type",
            "display_name",
            "schema_version",
            "description",
            "category",
            "icon",
            "version",
            "capability",
            "input_schema",
            "output_schema",
            "config_schema",
            "defaults",
            "examples",
            "required_credentials",
            "effect",
        }
        extra = {key: value for key, value in raw.items() if key not in known}
        examples = tuple(
            as_mapping(example, field="examples") or {}
            for example in (as_sequence(raw.get("examples"), field="examples", default=()) or ())
        )
        required_credentials = tuple(
            CredentialRequirement.from_mapping(as_mapping(item, field="required_credentials") or {})
            for item in (
                as_sequence(
                    raw.get("required_credentials"), field="required_credentials", default=()
                )
                or ()
            )
        )
        return cls(
            node_type=as_str(raw.get("node_type"), field="node_type") or "",
            display_name=as_str(raw.get("display_name"), field="display_name") or "",
            schema_version=as_int(raw.get("schema_version"), field="schema_version", default=1)
            or 1,
            description=as_str(raw.get("description"), field="description") or "",
            category=as_str(raw.get("category"), field="category") or "core",
            icon=as_str(raw.get("icon"), field="icon") or "",
            version=as_str(raw.get("version"), field="version") or "1.0.0",
            capability=as_str(raw.get("capability"), field="capability"),
            input_schema=as_mapping(raw.get("input_schema"), field="input_schema"),
            output_schema=as_mapping(raw.get("output_schema"), field="output_schema"),
            config_schema=as_mapping(raw.get("config_schema"), field="config_schema"),
            defaults=as_mapping(raw.get("defaults"), field="defaults") or {},
            examples=examples,
            required_credentials=required_credentials,
            effect=_effect_from_wire(raw.get("effect")),
            extra=extra,
        )

    @classmethod
    def from_manifest(cls, manifest: NodeManifest) -> NodeContract:
        """Build a contract from an SDK :class:`NodeManifest`.

        This is the explicit adapter between the node ecosystem (the SDK
        ``NodeManifest``) and the capability ecosystem (``NodeContract``).
        Identity fields map one-to-one and ``config_schema`` is carried over
        (an empty mapping means untyped, same as ``None``). The manifest's
        ``input_keys``/``output_keys`` are bare names, not JSON Schemas, so
        they cannot be expressed as ``input_schema``/``output_schema``; they
        are preserved verbatim in ``extra`` so no information is lost. All
        capability-only fields stay unset.

        The SDK is referenced only for typing; this method reads the
        manifest's documented attributes, so ``flowforge_contracts`` keeps
        zero runtime dependencies.

        Raises:
            ValueError: If ``manifest.version`` is blank (the contract
                requires a non-blank version).
        """
        extra: dict[str, object] = {}
        if manifest.input_keys:
            extra["input_keys"] = list(manifest.input_keys)
        if manifest.output_keys:
            extra["output_keys"] = list(manifest.output_keys)
        return cls(
            effect=_effect_from_wire(getattr(manifest, "effect", None)),
            node_type=manifest.node_type,
            display_name=manifest.display_name,
            description=manifest.description,
            category=manifest.category,
            icon=manifest.icon,
            version=manifest.version,
            config_schema=dict(manifest.config_schema) if manifest.config_schema else None,
            required_credentials=tuple(
                CredentialRequirement(
                    name=spec.name,
                    credential_type=spec.credential_type,
                    purpose=spec.purpose,
                    scopes=spec.scopes,
                    optional=spec.optional,
                )
                for spec in manifest.required_credentials
            ),
            extra=extra,
        )


@dataclass(frozen=True, slots=True)
class CapabilityManifest:
    """Language-neutral description of a plugin and its capabilities.

    Attributes:
        id: Full dotted identifier of the capability (for example
            ``"mini.google"``); the canonical ``namespace`` for its nodes.
        namespace: Top-level namespace the capability owns.
        display_name: Human-readable name.
        version: Semver-ish version of the capability.
        schema_version: Version of the manifest shape.
        description: Human-readable summary.
        author: Publisher of the capability.
        icon: Optional icon identifier.
        tags: Free-form tags for discovery and search.
        categories: Groupings used by the editor palette.
        nodes: Every node type the capability exposes.
        supported_runtime: How the host should run the plugin.
        min_protocol_version: Oldest plugin protocol version the plugin
            accepts.
        compatibility: Constraints on the environment (platform, memory, ...).
        permissions: What this plugin declares it needs to reach. Reviewed by
            an operator before installation; only ``credentials`` is enforced
            by the runtime (see :class:`PluginPermission`).
        extra: Forward-compat fields published by newer plugin versions.
    """

    id: str
    namespace: str
    display_name: str
    version: str
    schema_version: int = 1
    description: str = ""
    author: str = ""
    icon: str = ""
    tags: tuple[str, ...] = ()
    categories: tuple[str, ...] = ()
    nodes: tuple[NodeContract, ...] = ()
    supported_runtime: RuntimeKind = RuntimeKind.IN_PROCESS
    min_protocol_version: str = DEFAULT_MIN_PROTOCOL_VERSION
    compatibility: Mapping[str, object] = field(default_factory=dict)
    permissions: tuple[PluginPermission, ...] = ()
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("id must not be blank")
        if not self.namespace.strip():
            raise ValueError("namespace must not be blank")
        if not self.display_name.strip():
            raise ValueError("display_name must not be blank")
        if not self.version.strip():
            raise ValueError("version must not be blank")
        if not self.min_protocol_version.strip():
            raise ValueError("min_protocol_version must not be blank")
        if self.schema_version < 1:
            raise ValueError(f"schema_version must be >= 1, got {self.schema_version}")
        node_types: set[str] = set()
        for node in self.nodes:
            if node.node_type in node_types:
                raise ValueError(f"duplicate node_type {node.node_type!r} in manifest {self.id!r}")
            node_types.add(node.node_type)
        object.__setattr__(self, "tags", tuple(self.tags))
        object.__setattr__(self, "categories", tuple(self.categories))
        object.__setattr__(self, "nodes", tuple(self.nodes))
        object.__setattr__(self, "compatibility", freeze_mapping(self.compatibility))
        object.__setattr__(self, "permissions", tuple(dict.fromkeys(self.permissions)))
        object.__setattr__(self, "extra", freeze_mapping(self.extra))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation.

        Unknown ``extra`` fields are merged into the output; known fields are
        authoritative and always win.
        """
        data: dict[str, object] = dict(self.extra)
        data.update(
            {
                "schema_version": self.schema_version,
                "id": self.id,
                "namespace": self.namespace,
                "display_name": self.display_name,
                "version": self.version,
                "description": self.description,
                "author": self.author,
                "icon": self.icon,
                "tags": list(self.tags),
                "categories": list(self.categories),
                "nodes": [node.to_mapping() for node in self.nodes],
                "supported_runtime": self.supported_runtime.value,
                "min_protocol_version": self.min_protocol_version,
                "compatibility": dict(self.compatibility),
                "permissions": [permission.value for permission in self.permissions],
            }
        )
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> CapabilityManifest:
        """Build a manifest from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or is structurally
                invalid.
        """
        raw = dict(mapping)
        known = {
            "schema_version",
            "id",
            "namespace",
            "display_name",
            "version",
            "description",
            "author",
            "icon",
            "tags",
            "categories",
            "nodes",
            "supported_runtime",
            "min_protocol_version",
            "compatibility",
            "permissions",
        }
        extra = {key: value for key, value in raw.items() if key not in known}
        nodes = tuple(
            NodeContract.from_mapping(as_mapping(item, field="nodes") or {})
            for item in (as_sequence(raw.get("nodes"), field="nodes", default=()) or ())
        )
        return cls(
            id=as_str(raw.get("id"), field="id") or "",
            namespace=as_str(raw.get("namespace"), field="namespace") or "",
            display_name=as_str(raw.get("display_name"), field="display_name") or "",
            version=as_str(raw.get("version"), field="version") or "",
            schema_version=as_int(raw.get("schema_version"), field="schema_version", default=1)
            or 1,
            description=as_str(raw.get("description"), field="description") or "",
            author=as_str(raw.get("author"), field="author") or "",
            icon=as_str(raw.get("icon"), field="icon") or "",
            tags=tuple(
                str(tag) for tag in (as_sequence(raw.get("tags"), field="tags", default=()) or ())
            ),
            categories=tuple(
                str(category)
                for category in (
                    as_sequence(raw.get("categories"), field="categories", default=()) or ()
                )
            ),
            nodes=nodes,
            supported_runtime=strenum_from_wire(
                RuntimeKind, raw.get("supported_runtime", RuntimeKind.IN_PROCESS.value)
            ),
            min_protocol_version=as_str(
                raw.get("min_protocol_version"), field="min_protocol_version"
            )
            or DEFAULT_MIN_PROTOCOL_VERSION,
            compatibility=as_mapping(raw.get("compatibility"), field="compatibility") or {},
            permissions=_permissions_from_wire(raw.get("permissions")),
            extra=extra,
        )
