"""Node authoring primitives for FlowOS plugins.

Third-party plugins subclass :class:`BaseNode`, declare a :class:`NodeManifest`,
and are executed with a :class:`NodeContext`, returning a :class:`NodeResult`.
This module is the entire public surface of the SDK and has zero dependencies.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from ipaddress import IPv4Address, IPv6Address, ip_address
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar
from urllib.parse import urlparse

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


class NodeEffect(StrEnum):
    """What a node does to the outside world, and how it may be retried.

    FlowOS retries a node that *reports* failure according to its retry policy,
    whatever its effect — the node asserted the outcome. This declaration
    governs the harder case: the answer was **lost** (the plugin process died,
    the transport closed, the request timed out). The work may or may not have
    happened, and only the node author knows whether repeating it is safe.

    Declare the truth. The default is the conservative one.
    """

    PURE = "pure"
    """No I/O; output depends only on input. Always safe to repeat."""

    READ_ONLY = "read_only"
    """Reads external state, changes nothing. Always safe to repeat."""

    IDEMPOTENT = "idempotent"
    """Changes external state, but the service absorbs a repeat carrying the
    same :attr:`NodeContext.idempotency_key` instead of applying it twice.

    This is a promise about the **external service**, not about your code.
    Declare it only when the service genuinely deduplicates — an HTTP API that
    honours ``Idempotency-Key``, an upsert keyed on a stable id. If you are not
    sure, you are not sure: leave it ``UNSAFE``.
    """

    UNSAFE = "unsafe"
    """Changes external state with no deduplication; **not** safe to repeat.

    The default. A node whose answer is lost is marked ``UNKNOWN`` and the run
    stops, so a human can reconcile rather than the runtime silently sending a
    second notification or taking a second payment.
    """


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


def _as_effect(value: object) -> NodeEffect:
    """Coerce a wire ``effect`` value, defaulting to the conservative option.

    An unrecognized effect from a newer plugin degrades to ``UNSAFE`` rather
    than being rejected: an older host must stay forward-compatible, and the
    safe reading of "I do not understand what this node does" is "do not
    assume repeating it is safe".
    """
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
        effect: What this node does to the outside world, which decides whether
            FlowOS may retry it when the outcome is lost rather than reported.
            Defaults to :attr:`NodeEffect.UNSAFE` so an author who has not
            considered retry safety cannot accidentally opt into duplicate
            side effects.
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
    effect: NodeEffect = NodeEffect.UNSAFE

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
            "effect": self.effect.value,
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
            effect=_as_effect(mapping.get("effect")),
        )


@dataclass(frozen=True, slots=True)
class NodeResult:
    """Outcome of a node run.

    A result is a success carrying ``outputs``, a failure carrying an
    ``error`` message, or a suspension that pauses the run until a caller
    resumes it with a payload. Use the :meth:`success`, :meth:`failure`, and
    :meth:`suspend` factories.
    """

    outputs: Mapping[str, object] = field(default_factory=dict)
    error: str | None = None
    reason: str | None = None
    _suspended: bool = field(default=False, repr=False)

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

    @classmethod
    def suspend(cls, *, reason: str | None = None) -> NodeResult:
        """Build a result that pauses the run until it is resumed with a payload.

        The engine stops the run at this node, checkpoints it, and transitions
        the execution to ``paused``. The run continues only when a caller
        posts a decision to ``POST /executions/{execution_id}/resume`` — the
        host, not this node, supplies the eventual output, so a suspended
        result carries no ``outputs`` and no ``error``.

        Args:
            reason: Optional human-readable note about what the run is
                waiting for, surfaced to operators.
        """
        return cls(reason=reason, _suspended=True)

    @property
    def succeeded(self) -> bool:
        """Return ``True`` when the node completed without an error.

        Unrelated to :attr:`suspended`: a suspended result is neither a
        reported success nor a reported failure, so callers that care about
        pausing must check :attr:`suspended` first.
        """
        return self.error is None

    @property
    def suspended(self) -> bool:
        """Return ``True`` when this result pauses the run rather than ending it."""
        return self._suspended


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
        attempt: One-based attempt number within the current ``iteration``;
            ``1`` is the first try. It changes on retry and for no other
            reason, so ``attempt > 1`` means "I already tried this" even for a
            node inside a loop body, which starts each pass at ``1``.
        iteration: One-based loop iteration; ``1`` for a node that is not
            inside a loop body, and for the first pass through one. Unlike
            ``attempt``, a new iteration is a *new intended side effect*
            rather than a repeat of the previous one, so it participates in
            :attr:`correlation_id`.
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
        trace_id: W3C trace id (32 lowercase hex characters) of the enclosing
            distributed trace, or ``None`` when tracing is not active. This is
            a *trace* identifier — never a workflow or execution identifier —
            and nodes should forward it to external services so a call can be
            correlated end to end.
    """

    workflow_id: UUID
    execution_id: UUID
    node_id: str
    node_name: str
    attempt: int
    iteration: int = 1
    config: Mapping[str, object] = field(default_factory=dict)
    inputs: Mapping[str, object] = field(default_factory=dict)
    workflow_inputs: Mapping[str, object] = field(default_factory=dict)
    credentials: Mapping[str, object] = field(default_factory=dict)
    trace_id: str | None = None

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValueError(f"attempt must be >= 1, got {self.attempt}")
        if self.iteration < 1:
            raise ValueError(f"iteration must be >= 1, got {self.iteration}")
        object.__setattr__(self, "config", MappingProxyType(dict(self.config)))
        object.__setattr__(self, "inputs", MappingProxyType(dict(self.inputs)))
        object.__setattr__(self, "workflow_inputs", MappingProxyType(dict(self.workflow_inputs)))
        object.__setattr__(self, "credentials", MappingProxyType(dict(self.credentials)))

    @property
    def correlation_id(self) -> str:
        """Business correlation key for this logical node operation.

        Derived as ``"<execution_id>:<node_id>"``, so it is **stable across
        retries** of the same node in the same run and **distinct between
        different nodes** of that run. Send it to external services as the
        correlation identifier so their records line up with FlowOS runs.

        A node inside a loop body runs once per iteration, and each iteration
        is a *separate intended side effect* rather than a repeat of the last.
        Iterations after the first therefore widen the scope with ``#<n>``,
        giving ``"<execution_id>#<iteration>:<node_id>"``. The suffix sits on
        the execution id rather than the node id because a node id is a
        free-form authored string: appending to it would let a node literally
        named ``"send#2"`` collide with iteration 2 of a node named ``"send"``,
        whereas an execution id is a UUID and can contain neither ``#`` nor
        ``:``. The first iteration keeps the historical two-part form, so
        workflows without loops — and any key an external service has already
        stored for them — are unaffected.
        """
        scope = (
            self.execution_id if self.iteration == 1 else f"{self.execution_id}#{self.iteration}"
        )
        return f"{scope}:{self.node_id}"

    @property
    def idempotency_key(self) -> str:
        """Key an external service can use to deduplicate this operation.

        Identical to :attr:`correlation_id`: one logical side effect per node
        per loop iteration per run. Because it does not include
        :attr:`attempt`, a retried node re-sends the same key and a
        well-behaved service replays the original result instead of performing
        the side effect twice. Because it *does* include :attr:`iteration`, a
        loop that sends three notifications sends three, rather than having the
        second and third suppressed as replays of the first.
        """
        return self.correlation_id


#: URL schemes an integration node may target.
ALLOWED_URL_SCHEMES = frozenset({"http", "https"})


def _is_public_address(address: IPv4Address | IPv6Address) -> bool:
    """Return whether a parsed IP address is in a publicly routable range."""
    return not (
        address.is_loopback
        or address.is_link_local
        or address.is_private
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
    )


def _looks_like_a_hostname(host: str) -> bool:
    """Return whether *host* is a DNS name rather than an encoded address.

    A real hostname's last label always contains a letter — there is no
    all-numeric TLD. Requiring one closes the classic SSRF bypass where a
    loopback address is written in a form :func:`ipaddress.ip_address` refuses
    but the network stack still resolves: ``http://2130706433``,
    ``http://0177.0.0.1``, ``http://0x7f.1``. Those parse as "not an IP" and
    would otherwise sail through as if they were domain names.
    """
    last_label = host.rsplit(".", 1)[-1]
    return any(character.isalpha() for character in last_label)


def _is_public_host(host: str) -> bool:
    """Return whether *host* is safe to reach without an explicit allowance."""
    if host == "localhost" or host.endswith(".localhost"):
        return False
    try:
        return _is_public_address(ip_address(host))
    except ValueError:
        pass
    # Not a canonical IP literal. Either it is a hostname — accepted, since DNS
    # rebinding is out of scope for a static check — or it is an address in a
    # legacy encoding, which is refused rather than trusted.
    return _looks_like_a_hostname(host)


def resolve_endpoint(
    configured: object,
    *,
    default: str,
    allowed_hosts: Collection[str] = (),
    key: str = "base_url",
) -> str:
    """Validate and normalize the service endpoint an integration node calls.

    Integration nodes take their target from node configuration, and node
    configuration is written by workflow authors. Without a check that turns
    any such node into a general-purpose fetcher: a workflow author could
    point it at an internal address and read the response back as node output,
    bypassing the SSRF guard the platform applies to ``core.http.request``.

    The rule is "operator decides what is internal":

    * ``configured`` may be omitted, in which case *default* is used — an
      operator-controlled value (typically an environment variable), so the
      usual ``http://127.0.0.1:...`` development default stays workable;
    * a configured endpoint whose host matches *default*'s host, or appears in
      *allowed_hosts*, is accepted whatever its address range — these are the
      deployment's own declared services;
    * any other configured endpoint must be a public address. Loopback,
      link-local, private, multicast, reserved, and unspecified addresses are
      refused.

    Fails closed: an unparseable or non-HTTP endpoint is rejected rather than
    passed through.

    Args:
        configured: The raw ``base_url`` value from node configuration;
            ``None`` selects *default*.
        default: Operator-configured endpoint used when none is configured,
            and always trusted.
        allowed_hosts: Additional hostnames the operator declares reachable.
        key: Configuration key name, used in error messages.

    Returns:
        The endpoint with any trailing slash removed.

    Raises:
        ValueError: If the endpoint is malformed, uses an unsupported scheme,
            has no host, or targets a non-public address that the operator has
            not declared.
    """
    if configured is None:
        url = default
    elif isinstance(configured, str) and configured.strip():
        url = configured.strip()
    else:
        raise ValueError(f"config key {key!r} must be a non-empty string")

    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in ALLOWED_URL_SCHEMES:
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError(f"config key {key!r} must include a host")

    default_host = (urlparse(default).hostname or "").rstrip(".").lower()
    declared = {name.strip().rstrip(".").lower() for name in allowed_hosts if name.strip()}
    if host != default_host and host not in declared and not _is_public_host(host):
        raise ValueError(
            f"config key {key!r} targets non-public host {host!r}; "
            "the operator must declare it as an allowed host"
        )
    return url.rstrip("/")


class PluginPermission(StrEnum):
    """What a plugin needs to reach, declared for operator review.

    Separate from what a plugin *provides*. An operator installing a
    third-party package wants to know it talks to the network and receives
    credentials before they install it, not after.

    Only :attr:`CREDENTIALS` is enforced by the runtime — a node that declares
    ``required_credentials`` in a capability that did not request the
    permission is refused at registration. The rest are declarations: FlowOS
    cannot stop Python code from opening a socket, and the plugin API says so
    rather than implying a sandbox that does not exist.
    """

    NETWORK = "network"
    FILESYSTEM = "filesystem"
    CREDENTIALS = "credentials"
    ENVIRONMENT = "environment"
    SUBPROCESS = "subprocess"


#: How a host should run a plugin, mirroring ``flowforge_contracts.RuntimeKind``.
RUNTIME_IN_PROCESS = "in_process"
RUNTIME_PROCESS = "process"
RUNTIME_REMOTE = "remote"


def _permission_values(
    permissions: Sequence[PluginPermission | str],
    *,
    capability_id: str,
    nodes: Sequence[NodeManifest],
) -> list[str]:
    """Normalize declared permissions and check the one that is enforced.

    Raises:
        ValueError: If a node declares credentials but the capability does not
            request the ``credentials`` permission. Caught here, at authoring
            time, rather than at registration in somebody else's deployment.
    """
    values: list[str] = []
    for permission in permissions:
        value = permission.value if isinstance(permission, PluginPermission) else str(permission)
        try:
            PluginPermission(value)
        except ValueError:
            raise ValueError(f"unknown plugin permission {value!r}") from None
        if value not in values:
            values.append(value)
    needs_credentials = [node.node_type for node in nodes if node.required_credentials]
    if needs_credentials and PluginPermission.CREDENTIALS.value not in values:
        raise ValueError(
            f"capability {capability_id!r} node(s) {sorted(needs_credentials)} require "
            f"credentials, so the capability must declare the "
            f"{PluginPermission.CREDENTIALS.value!r} permission"
        )
    return values


def capability_manifest(
    *,
    capability_id: str,
    display_name: str,
    version: str,
    nodes: Sequence[NodeManifest],
    namespace: str | None = None,
    description: str = "",
    author: str = "",
    icon: str = "",
    tags: Sequence[str] = (),
    categories: Sequence[str] = (),
    supported_runtime: str = RUNTIME_IN_PROCESS,
    min_protocol_version: str = "1.0",
    permissions: Sequence[PluginPermission | str] = (),
) -> dict[str, object]:
    """Build the capability manifest a plugin publishes about itself.

    A plugin declares one capability describing what it is and which node types
    it provides. The host discovers it through the ``flowforge.capabilities``
    entry-point group, validates it, and uses it as the contract a plugin
    runtime is held to — a runtime may only serve the node types listed here.

    Deriving ``nodes`` from the very :class:`NodeManifest` objects the node
    classes already declare is deliberate: it removes the possibility of a
    manifest promising a node type that no node implements, which is otherwise
    the easiest way to break a plugin at run time rather than at startup.

    Args:
        capability_id: Dotted capability id, unique across the deployment (for
            example ``"notifly"``). Must start with ``namespace``.
        display_name: Human-readable name.
        version: Semver-ish version of the capability.
        nodes: Manifests of every node type this capability provides.
        namespace: Top-level namespace the capability owns; defaults to
            *capability_id*. Every node type must start with
            ``"<namespace>."``.
        description: Human-readable summary.
        author: Publisher of the capability.
        icon: Optional icon identifier.
        tags: Free-form discovery tags.
        categories: Editor palette groupings.
        supported_runtime: ``"in_process"``, ``"process"``, or ``"remote"``.
        min_protocol_version: Oldest plugin protocol version this plugin
            accepts from a host.
        permissions: What this plugin needs to reach. Declaring
            :attr:`PluginPermission.CREDENTIALS` is **required** if any node
            declares ``required_credentials``; the host refuses to register a
            capability that asks for secrets without saying so.

    Returns:
        The manifest as a plain JSON-compatible mapping — the SDK stays
        dependency-free, and the host parses it into its own contract type.

    Raises:
        ValueError: If ``capability_id``/``display_name``/``version`` are
            blank, ``nodes`` is empty, ``capability_id`` does not start with
            ``namespace``, or a node type falls outside ``namespace``.
    """
    if not capability_id.strip():
        raise ValueError("capability id must not be blank")
    if not display_name.strip():
        raise ValueError("capability display_name must not be blank")
    if not version.strip():
        raise ValueError("capability version must not be blank")
    resolved_namespace = (namespace or capability_id).strip()
    if not resolved_namespace:
        raise ValueError("capability namespace must not be blank")
    if not capability_id.startswith(resolved_namespace):
        raise ValueError(
            f"capability id {capability_id!r} must start with namespace {resolved_namespace!r}"
        )
    manifests = tuple(nodes)
    if not manifests:
        raise ValueError(f"capability {capability_id!r} must declare at least one node")
    seen: set[str] = set()
    for manifest in manifests:
        if not manifest.node_type.startswith(f"{resolved_namespace}."):
            raise ValueError(
                f"node type {manifest.node_type!r} must start with namespace {resolved_namespace!r}"
            )
        if manifest.node_type in seen:
            raise ValueError(
                f"duplicate node type {manifest.node_type!r} in capability {capability_id!r}"
            )
        seen.add(manifest.node_type)
    return {
        "schema_version": 1,
        "id": capability_id,
        "namespace": resolved_namespace,
        "display_name": display_name,
        "version": version,
        "description": description,
        "author": author,
        "icon": icon,
        "tags": list(tags),
        "categories": list(categories),
        "nodes": [manifest.to_mapping() for manifest in manifests],
        "supported_runtime": supported_runtime,
        "min_protocol_version": min_protocol_version,
        "permissions": _permission_values(
            permissions, capability_id=capability_id, nodes=manifests
        ),
    }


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
