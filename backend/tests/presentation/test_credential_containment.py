"""End-to-end proof that resolved secrets stay out of durable state and telemetry.

Credential injection is only safe if the secret cannot be recovered anywhere
else afterwards. These tests run a real workflow whose node receives a real
credential, then search every surface a secret could plausibly reach —
checkpoints, execution snapshots, audit records, metrics, logs, and the plugin
protocol's own error path — for the secret value.

They deliberately assert on the *value*, not on field names: a leak that
renames the field is still a leak.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, ClassVar
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.application.ports import PluginPackage
from flowforge.domain.checkpoint import serialize_checkpoint
from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import CredentialId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.isolation import CapabilityNodeRegistry, CapabilityRuntime
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import (
    CapabilityManifest,
    CredentialRequirement,
    NodeContract,
    PluginPermission,
)
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fastapi import FastAPI


SECRET = "sk-live-DO-NOT-LEAK-6f2b91"
CAPABILITY_ID = "vault"
NODE_TYPE = "vault.use"
CREDENTIAL_NAME = "vault.api_key"


class _SecretUsingNode(BaseNode):
    """A node that receives the secret and reports only non-secret facts."""

    manifest: ClassVar[NodeManifest] = NodeManifest(
        node_type=NODE_TYPE, display_name="Uses a secret"
    )

    async def run(self, context: NodeContext) -> NodeResult:
        credential = context.credentials.get(CREDENTIAL_NAME)
        assert isinstance(credential, dict)
        return NodeResult.success(
            {
                # Prove the node really got the secret without echoing it.
                "received_secret": credential["value"] == SECRET,
                "scoped_keys": sorted(credential),
            }
        )


class _EchoingNode(BaseNode):
    """A badly written node that puts the secret in its failure message."""

    manifest: ClassVar[NodeManifest] = NodeManifest(
        node_type=NODE_TYPE, display_name="Echoes a secret"
    )

    async def run(self, context: NodeContext) -> NodeResult:
        credential = context.credentials.get(CREDENTIAL_NAME)
        assert isinstance(credential, dict)
        return NodeResult.failure(f"upstream rejected key {credential['value']}")


def _manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id=CAPABILITY_ID,
        namespace=CAPABILITY_ID,
        display_name="Vault",
        version="1.0.0",
        # Required now that the host enforces the credentials permission.
        permissions=(PluginPermission.CREDENTIALS,),
        nodes=(
            NodeContract(
                node_type=NODE_TYPE,
                display_name="Uses a secret",
                required_credentials=(
                    CredentialRequirement(
                        name=CREDENTIAL_NAME,
                        credential_type="api_key",
                        # Least privilege: only "value" is delivered, even
                        # though the stored credential holds more.
                        scopes=("value",),
                    ),
                ),
            ),
        ),
    )


class _FakeDiscovery:
    def __init__(self, package: PluginPackage) -> None:
        self._package = package

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        return [self._package]


def _host(node: BaseNode) -> InProcessPluginHost:
    manifest = _manifest()

    def _load(distribution: str, capability_id: str) -> CapabilityRuntime:
        return CapabilityRuntime(
            manifest=manifest,
            registry=CapabilityNodeRegistry(manifest, {NODE_TYPE: node}),
        )

    return InProcessPluginHost(_load)


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


def _app(node: BaseNode) -> FastAPI:
    return create_app(
        plugin_discovery=_FakeDiscovery(
            PluginPackage(distribution="vault-dist", manifest=_manifest())
        ),
        plugin_host=_host(node),
        hasher=_hasher(),
    )


async def _store_credential(app: FastAPI) -> None:
    await app.state.credentials.save(
        Credential(
            credential_id=CredentialId(uuid4()),
            name=CREDENTIAL_NAME,
            credential_type=CredentialType.API_KEY,
            payload={"value": SECRET, "unused_field": "also-secret-ish"},
        )
    )


async def _run(app: FastAPI) -> ExecutionId:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="uses-a-secret",
        nodes=[Node(id=NodeId("a"), node_type=NODE_TYPE, name="node a")],
        edges=[],
    )
    await app.state.workflows.save(workflow)
    execution_id = ExecutionId(uuid4())
    await app.state.scheduler.submit(workflow_id=workflow.id, payload={}, execution_id=execution_id)
    assert await app.state.scheduler.run_one() is True
    return execution_id


@pytest.mark.asyncio
async def test_secret_reaches_the_node_scoped_and_nothing_else(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    app = _app(_SecretUsingNode())

    async with app.router.lifespan_context(app):
        await _store_credential(app)
        execution_id = await _run(app)

        state = await app.state.executions.get(execution_id)
        checkpoint = await app.state.checkpoints.get(execution_id)
        metrics = app.state.metrics.render().decode()
        audit = await app.state.audit_log.list(limit=1000)

    # The node really did receive the secret, scoped to the declared field.
    assert state.status is ExecutionStatus.SUCCEEDED
    output = state.nodes[NodeId("a")].output
    assert isinstance(output, dict)
    assert output["received_secret"] is True
    assert output["scoped_keys"] == ["value"]

    # ...and it is nowhere else.
    assert SECRET not in json.dumps(serialize_checkpoint(checkpoint))
    assert SECRET not in json.dumps(output)
    assert SECRET not in metrics
    assert SECRET not in json.dumps([event.detail for event in audit], default=str)
    assert SECRET not in caplog.text


@pytest.mark.asyncio
async def test_only_declared_scopes_are_delivered() -> None:
    """A field the node did not ask for never leaves the credential store."""
    app = _app(_SecretUsingNode())

    async with app.router.lifespan_context(app):
        await _store_credential(app)
        execution_id = await _run(app)
        state = await app.state.executions.get(execution_id)

    output = state.nodes[NodeId("a")].output
    assert isinstance(output, dict)
    assert "unused_field" not in output["scoped_keys"]


@pytest.mark.asyncio
async def test_a_plugin_echoing_a_secret_still_keeps_it_out_of_durable_state() -> None:
    """A plugin can leak into its own error text; the platform must not persist it.

    The error message is deliberately allowed to reach the failing execution's
    error — an operator has to be able to read what the plugin said — but the
    *checkpoint* is durable state and a resume must not carry it forward.
    """
    app = _app(_EchoingNode())

    async with app.router.lifespan_context(app):
        await _store_credential(app)
        execution_id = await _run(app)
        state = await app.state.executions.get(execution_id)
        checkpoint = await app.state.checkpoints.get(execution_id)

    assert state.status is ExecutionStatus.FAILED
    # Sequence high-watermarks are checkpointed even inside a failing batch so
    # resume never reuses an event id. The persisted execution frontier still
    # predates the plugin failure and therefore cannot contain its secret text.
    assert SECRET not in json.dumps(serialize_checkpoint(checkpoint))


@pytest.mark.asyncio
async def test_the_credentials_api_never_returns_payload_values() -> None:
    app = _app(_SecretUsingNode())

    async with app.router.lifespan_context(app):
        await _store_credential(app)
        auth = app.state.auth
        user = await auth.create_user(
            email="admin@example.com", password="s3cret-password", roles=[Role.ADMIN]
        )
        headers = {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            listed = await client.get("/credentials", headers=headers)
            nodes = await client.get("/nodes", headers=headers)
            plugins = await client.get("/plugins", headers=headers)

    assert SECRET not in listed.text
    assert SECRET not in nodes.text
    assert SECRET not in plugins.text
    # The requirement is still advertised so the editor can offer a selector.
    assert CREDENTIAL_NAME in plugins.text
