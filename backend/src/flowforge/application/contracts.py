"""Contract validation — translating wire manifests into domain identity.

The application layer owns the translation between the language-neutral
:class:`~flowforge_contracts.capability.CapabilityManifest` (wire format) and
the domain's :class:`~flowforge.domain.capability.CapabilityIdentity`. This
module performs that translation and validates structural invariants that the
domain does not enforce (the domain assumes the application layer has already
done structural validation).

The domain never imports the contracts package; this module is the only place
the two worlds meet.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from flowforge_contracts.capability import PluginPermission

if TYPE_CHECKING:
    from flowforge.domain.capability import CapabilityIdentity
    from flowforge_contracts.capability import CapabilityManifest


class ContractError(Exception):
    """Raised when a manifest violates a structural invariant."""


@dataclass(frozen=True, slots=True)
class ContractViolation:
    """A single problem found during manifest validation.

    Attributes:
        field: Dot-separated path to the invalid field (for example
            ``"nodes[0].node_type"``).
        message: Human-readable description of the problem.
    """

    field: str
    message: str


class ManifestValidationError(ContractError):
    """Raised when a manifest fails structural validation.

    Attributes:
        violations: Every issue found, in stable order.
    """

    def __init__(self, violations: tuple[ContractViolation, ...]) -> None:
        self.violations = violations
        detail = "; ".join(f"{v.field}: {v.message}" for v in self.violations)
        super().__init__(f"manifest validation failed: {detail}")


def validate_manifest(manifest: CapabilityManifest) -> tuple[ContractViolation, ...]:
    """Check *manifest* for structural problems without raising.

    This validates invariants that the contracts package does not enforce:
    namespace prefix rules, node type key format, and minimum content.

    Returns:
        A tuple of violations; empty when the manifest is structurally sound.
    """
    violations: list[ContractViolation] = []

    if not manifest.id.strip():
        violations.append(ContractViolation("id", "must not be blank"))
    if not manifest.namespace.strip():
        violations.append(ContractViolation("namespace", "must not be blank"))
    if not manifest.version.strip():
        violations.append(ContractViolation("version", "must not be blank"))

    if manifest.id and manifest.namespace and not manifest.id.startswith(manifest.namespace):
        violations.append(
            ContractViolation(
                "id",
                f"id {manifest.id!r} must start with namespace {manifest.namespace!r}",
            )
        )

    if not manifest.nodes:
        violations.append(ContractViolation("nodes", "manifest must declare at least one node"))

    for index, node in enumerate(manifest.nodes):
        prefix = f"nodes[{index}]"
        if not node.node_type.startswith(f"{manifest.namespace}."):
            violations.append(
                ContractViolation(
                    f"{prefix}.node_type",
                    f"node_type {node.node_type!r} must start with namespace "
                    f"{manifest.namespace!r}",
                )
            )
        # The one permission the runtime genuinely enforces. The SDK also
        # checks this at authoring time, but a third-party plugin can publish
        # any manifest it likes, so the host verifies rather than trusts:
        # secrets are never handed to a package that did not declare it needs
        # them.
        if node.required_credentials and PluginPermission.CREDENTIALS not in manifest.permissions:
            violations.append(
                ContractViolation(
                    f"{prefix}.required_credentials",
                    f"node {node.node_type!r} requires credentials but capability "
                    f"{manifest.id!r} does not declare the "
                    f"{PluginPermission.CREDENTIALS.value!r} permission",
                )
            )

    return tuple(violations)


def manifest_to_identity(manifest: CapabilityManifest) -> CapabilityIdentity:
    """Translate a validated manifest into a domain capability identity.

    This is the bridge between the wire format and the domain. It projects
    the rich manifest down to the identity the domain needs, dropping
    wire-specific fields (``schema_version``, ``icon``, ``supported_runtime``,
    ``compatibility``) and converting node types to a ``frozenset``.

    Raises:
        ManifestValidationError: If the manifest fails structural validation.
    """
    from flowforge.domain.capability import CapabilityIdentity
    from flowforge.domain.ids import CapabilityId

    violations = validate_manifest(manifest)
    if violations:
        raise ManifestValidationError(violations)

    return CapabilityIdentity(
        id=CapabilityId(manifest.id),
        namespace=manifest.namespace,
        display_name=manifest.display_name,
        version=manifest.version,
        description=manifest.description,
        author=manifest.author,
        node_types=frozenset(node.node_type for node in manifest.nodes),
        tags=frozenset(manifest.tags),
        categories=frozenset(manifest.categories),
        min_protocol_version=manifest.min_protocol_version,
        extra=dict(manifest.extra),
    )
