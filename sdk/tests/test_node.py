"""Tests for the flowforge-sdk node authoring primitives."""

from __future__ import annotations

from uuid import UUID, uuid4

import pytest

from flowforge_sdk import (
    RUNTIME_IN_PROCESS,
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeManifest,
    NodeOutcome,
    NodeResult,
    PluginPermission,
    capability_manifest,
    resolve_endpoint,
)


class EchoNode(BaseNode):
    manifest = NodeManifest(node_type="test.echo", display_name="Echo")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({**context.config, "attempt": context.attempt})


def _context(**overrides: object) -> NodeContext:
    values: dict[str, object] = {
        "workflow_id": uuid4(),
        "execution_id": uuid4(),
        "node_id": "n1",
        "node_name": "Echo",
        "attempt": 1,
    }
    values.update(overrides)
    return NodeContext(**values)


def test_manifest_defaults() -> None:
    manifest = NodeManifest(node_type="core.noop", display_name="Noop")
    assert manifest.description == ""
    assert manifest.category == "core"
    assert manifest.version == "1.0.0"
    assert manifest.input_keys == ()
    assert manifest.output_keys == ()
    assert manifest.config_schema == {}


@pytest.mark.parametrize(
    ("node_type", "display_name"),
    [("", "X"), ("   ", "X"), ("core.x", ""), ("core.x", "   ")],
)
def test_manifest_rejects_blank_fields(node_type: str, display_name: str) -> None:
    with pytest.raises(ValueError, match="blank"):
        NodeManifest(node_type=node_type, display_name=display_name)


def test_manifest_to_mapping() -> None:
    manifest = NodeManifest(
        node_type="mini.google.search",
        display_name="Search",
        description="Web search",
        category="data",
        icon="search",
        version="2.1.0",
        input_keys=("query",),
        output_keys=("result", "suggestions"),
        config_schema={"max_results": {"type": "integer"}},
    )
    assert manifest.to_mapping() == {
        "node_type": "mini.google.search",
        "display_name": "Search",
        "description": "Web search",
        "category": "data",
        "icon": "search",
        "version": "2.1.0",
        "input_keys": ["query"],
        "output_keys": ["result", "suggestions"],
        "config_schema": {"max_results": {"type": "integer"}},
        "required_credentials": [],
        "effect": "unsafe",
    }


def test_manifest_to_mapping_defaults() -> None:
    manifest = NodeManifest(node_type="core.noop", display_name="Noop")
    assert manifest.to_mapping() == {
        "node_type": "core.noop",
        "display_name": "Noop",
        "description": "",
        "category": "core",
        "icon": "",
        "version": "1.0.0",
        "input_keys": [],
        "output_keys": [],
        "config_schema": {},
        "required_credentials": [],
        # Conservative by default: an author who has not considered retry
        # safety must not silently opt into duplicate side effects.
        "effect": "unsafe",
    }


def test_manifest_from_mapping_round_trip() -> None:
    manifest = NodeManifest(
        node_type="mini.google.search",
        display_name="Search",
        description="Web search",
        category="data",
        icon="search",
        version="2.1.0",
        input_keys=("query",),
        output_keys=("result",),
        config_schema={"max_results": {"type": "integer"}},
    )
    assert NodeManifest.from_mapping(manifest.to_mapping()) == manifest


def test_manifest_from_mapping_defaults() -> None:
    manifest = NodeManifest.from_mapping({"node_type": "a.b", "display_name": "B"})
    assert manifest.description == ""
    assert manifest.category == "core"
    assert manifest.icon == ""
    assert manifest.required_credentials == ()
    assert manifest.version == "1.0.0"
    assert manifest.input_keys == ()
    assert manifest.output_keys == ()
    assert manifest.config_schema == {}


def test_manifest_required_credentials_round_trip() -> None:
    manifest = NodeManifest(
        node_type="notifly.send",
        display_name="Send",
        required_credentials=(
            CredentialRequirementSpec(
                name="notifly.api_key",
                credential_type="api_key",
                purpose="NotiFly application API key",
                scopes=("value",),
            ),
        ),
    )
    restored = NodeManifest.from_mapping(manifest.to_mapping())
    assert restored == manifest


def test_manifest_from_mapping_rejects_malformed_credentials() -> None:
    with pytest.raises(ValueError, match="must be an object"):
        NodeManifest.from_mapping(
            {"node_type": "a.b", "display_name": "B", "required_credentials": ["nope"]}
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("node_type", 42),
        ("display_name", 42),
        ("input_keys", "query"),
        ("output_keys", "result"),
        ("config_schema", ["a"]),
    ],
)
def test_manifest_from_mapping_rejects_wrong_types(field: str, value: object) -> None:
    mapping = {"node_type": "a.b", "display_name": "B", field: value}
    with pytest.raises(ValueError, match=field):
        NodeManifest.from_mapping(mapping)


def test_manifest_from_mapping_rejects_blank() -> None:
    with pytest.raises(ValueError, match="blank"):
        NodeManifest.from_mapping({"display_name": "B"})


def test_result_success() -> None:
    result = NodeResult.success({"a": 1})
    assert result.succeeded
    assert result.error is None
    assert dict(result.outputs) == {"a": 1}


def test_result_failure() -> None:
    result = NodeResult.failure("boom")
    assert not result.succeeded
    assert result.error == "boom"
    assert result.outputs == {}


def test_result_suspend() -> None:
    result = NodeResult.suspend(reason="waiting for approval")
    assert result.suspended
    assert result.reason == "waiting for approval"
    assert result.outputs == {}
    assert result.error is None


def test_result_suspend_without_reason() -> None:
    result = NodeResult.suspend()
    assert result.suspended
    assert result.reason is None


def test_result_success_and_failure_are_not_suspended() -> None:
    assert not NodeResult.success({"a": 1}).suspended
    assert not NodeResult.failure("boom").suspended


def test_result_outputs_are_read_only() -> None:
    result = NodeResult.success({"a": 1})
    with pytest.raises(TypeError):
        result.outputs["b"] = 2  # type: ignore[index]
    assert dict(result.outputs) == {"a": 1}


def test_context_attempt_validation() -> None:
    with pytest.raises(ValueError, match="attempt"):
        _context(attempt=0)


def test_context_views_are_read_only() -> None:
    context = _context(config={"x": 1}, inputs={"y": 2}, workflow_inputs={"z": 3})
    with pytest.raises(TypeError):
        context.config["z"] = 3  # type: ignore[index]
    with pytest.raises(TypeError):
        context.inputs["w"] = 4  # type: ignore[index]
    with pytest.raises(TypeError):
        context.workflow_inputs["w"] = 5  # type: ignore[index]
    assert dict(context.config) == {"x": 1}
    assert dict(context.inputs) == {"y": 2}
    assert dict(context.workflow_inputs) == {"z": 3}


def test_context_defaults() -> None:
    context = _context()
    assert context.config == {}
    assert context.inputs == {}
    assert context.workflow_inputs == {}


def test_base_node_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError, match="abstract"):
        BaseNode()  # type: ignore[abstract]


def test_subclass_requires_manifest() -> None:
    with pytest.raises(TypeError, match="NodeManifest"):

        class MissingManifest(BaseNode):
            async def run(self, context: NodeContext) -> NodeResult:
                return NodeResult.success()


def test_subclass_requires_manifest_not_inherited() -> None:
    with pytest.raises(TypeError, match="NodeManifest"):

        class InheritsManifest(EchoNode):
            pass


async def test_node_run_round_trip() -> None:
    node = EchoNode()
    result = await node.run(_context(config={"greeting": "hi"}, attempt=2))
    assert result.succeeded
    assert result.outputs["greeting"] == "hi"
    assert result.outputs["attempt"] == 2


def test_outcome_enum_values() -> None:
    assert NodeOutcome.SUCCEEDED.value == "succeeded"
    assert NodeOutcome.FAILED.value == "failed"


class TestNodeContextIdentity:
    """Correlation and idempotency semantics nodes rely on for safe retries."""

    def _context(self, *, node_id: str = "n1", attempt: int = 1) -> NodeContext:
        return NodeContext(
            workflow_id=UUID("11111111-1111-1111-1111-111111111111"),
            execution_id=UUID("22222222-2222-2222-2222-222222222222"),
            node_id=node_id,
            node_name="node",
            attempt=attempt,
        )

    def test_correlation_id_combines_execution_and_node(self) -> None:
        assert self._context().correlation_id == ("22222222-2222-2222-2222-222222222222:n1")

    def test_correlation_id_is_stable_across_retries(self) -> None:
        """A retry must reuse the key so the external side effect deduplicates."""
        first = self._context(attempt=1).correlation_id
        third = self._context(attempt=3).correlation_id

        assert first == third

    def test_correlation_id_differs_between_nodes_of_one_run(self) -> None:
        """Two nodes are two side effects, even in the same execution."""
        assert (
            self._context(node_id="a").correlation_id != self._context(node_id="b").correlation_id
        )

    def test_idempotency_key_matches_the_correlation_id(self) -> None:
        context = self._context()
        assert context.idempotency_key == context.correlation_id

    def test_trace_id_defaults_to_none(self) -> None:
        """No tracer configured must mean "no trace", never a fabricated one."""
        assert self._context().trace_id is None

    def test_trace_id_is_carried_when_present(self) -> None:
        context = NodeContext(
            workflow_id=UUID("11111111-1111-1111-1111-111111111111"),
            execution_id=UUID("22222222-2222-2222-2222-222222222222"),
            node_id="n1",
            node_name="node",
            attempt=1,
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        )
        assert context.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"


class TestCapabilityManifest:
    """The plugin's self-description, built from the nodes it implements."""

    def _manifest(self, node_type: str = "acme.sum") -> NodeManifest:
        return NodeManifest(node_type=node_type, display_name="Sum")

    def test_builds_a_wire_ready_mapping(self) -> None:
        manifest = capability_manifest(
            capability_id="acme",
            display_name="Acme",
            version="1.2.3",
            nodes=[self._manifest()],
        )

        assert manifest["id"] == "acme"
        assert manifest["namespace"] == "acme"
        assert manifest["version"] == "1.2.3"
        assert manifest["supported_runtime"] == RUNTIME_IN_PROCESS
        assert manifest["schema_version"] == 1
        nodes = manifest["nodes"]
        assert isinstance(nodes, list)
        assert nodes[0]["node_type"] == "acme.sum"

    def test_namespace_defaults_to_the_capability_id(self) -> None:
        manifest = capability_manifest(
            capability_id="acme.tools",
            display_name="Acme",
            version="1.0.0",
            nodes=[self._manifest("acme.tools.sum")],
        )
        assert manifest["namespace"] == "acme.tools"

    def test_explicit_namespace_may_be_a_prefix_of_the_id(self) -> None:
        manifest = capability_manifest(
            capability_id="acme.tools",
            namespace="acme",
            display_name="Acme",
            version="1.0.0",
            nodes=[self._manifest()],
        )
        assert manifest["namespace"] == "acme"

    def test_rejects_a_node_type_outside_the_namespace(self) -> None:
        with pytest.raises(ValueError, match="must start with namespace"):
            capability_manifest(
                capability_id="acme",
                display_name="Acme",
                version="1.0.0",
                nodes=[self._manifest("other.sum")],
            )

    def test_rejects_an_id_outside_the_namespace(self) -> None:
        with pytest.raises(ValueError, match="must start with namespace"):
            capability_manifest(
                capability_id="acme",
                namespace="other",
                display_name="Acme",
                version="1.0.0",
                nodes=[self._manifest()],
            )

    def test_rejects_an_empty_node_list(self) -> None:
        with pytest.raises(ValueError, match="at least one node"):
            capability_manifest(
                capability_id="acme", display_name="Acme", version="1.0.0", nodes=[]
            )

    def test_rejects_duplicate_node_types(self) -> None:
        with pytest.raises(ValueError, match="duplicate node type"):
            capability_manifest(
                capability_id="acme",
                display_name="Acme",
                version="1.0.0",
                nodes=[self._manifest(), self._manifest()],
            )

    @pytest.mark.parametrize(
        ("field", "value"),
        [("capability_id", " "), ("display_name", " "), ("version", " ")],
    )
    def test_rejects_blank_identity_fields(self, field: str, value: str) -> None:
        kwargs: dict[str, object] = {
            "capability_id": "acme",
            "display_name": "Acme",
            "version": "1.0.0",
            "nodes": [self._manifest()],
        }
        kwargs[field] = value
        with pytest.raises(ValueError, match="must not be blank"):
            capability_manifest(**kwargs)  # type: ignore[arg-type]

    def test_carries_credential_requirements_from_the_node_manifest(self) -> None:
        node = NodeManifest(
            node_type="acme.send",
            display_name="Send",
            required_credentials=(CredentialRequirementSpec(name="acme.key", scopes=("value",)),),
        )

        manifest = capability_manifest(
            capability_id="acme",
            display_name="Acme",
            version="1.0.0",
            nodes=[node],
            permissions=[PluginPermission.CREDENTIALS],
        )

        nodes = manifest["nodes"]
        assert isinstance(nodes, list)
        assert nodes[0]["required_credentials"] == [
            {
                "name": "acme.key",
                "credential_type": "api_key",
                "purpose": "",
                "scopes": ["value"],
                "optional": False,
            }
        ]


class TestResolveEndpoint:
    """The outbound-endpoint policy every integration node shares."""

    DEFAULT = "http://127.0.0.1:8080"

    def test_absent_configuration_uses_the_operator_default(self) -> None:
        assert resolve_endpoint(None, default=self.DEFAULT) == self.DEFAULT

    def test_strips_a_trailing_slash(self) -> None:
        assert resolve_endpoint("https://api.example.com/", default=self.DEFAULT) == (
            "https://api.example.com"
        )

    def test_accepts_a_public_host(self) -> None:
        assert resolve_endpoint("https://api.example.com", default=self.DEFAULT) == (
            "https://api.example.com"
        )

    def test_accepts_the_operator_default_host_explicitly(self) -> None:
        """The localhost development default stays configurable by hand."""
        assert resolve_endpoint(self.DEFAULT, default=self.DEFAULT) == self.DEFAULT

    def test_accepts_a_different_port_on_the_default_host(self) -> None:
        assert resolve_endpoint("http://127.0.0.1:9999", default=self.DEFAULT) == (
            "http://127.0.0.1:9999"
        )

    def test_accepts_an_operator_declared_host(self) -> None:
        assert (
            resolve_endpoint(
                "http://10.0.0.7:8080", default=self.DEFAULT, allowed_hosts=("10.0.0.7",)
            )
            == "http://10.0.0.7:8080"
        )

    @pytest.mark.parametrize(
        "url",
        [
            "http://169.254.169.254",  # cloud metadata
            "http://10.1.2.3",  # private
            "http://192.168.0.1",  # private
            "http://localhost:9000",  # loopback name
            "http://sub.localhost",  # loopback name
            "http://[::1]:8080",  # loopback v6
            "http://0.0.0.0",  # unspecified
            "http://224.0.0.1",  # multicast
        ],
    )
    def test_rejects_undeclared_non_public_hosts(self, url: str) -> None:
        with pytest.raises(ValueError, match="non-public host"):
            resolve_endpoint(url, default="https://api.example.com")

    @pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://example.com", "gopher://x"])
    def test_rejects_non_http_schemes(self, url: str) -> None:
        with pytest.raises(ValueError, match="unsupported URL scheme"):
            resolve_endpoint(url, default=self.DEFAULT)

    def test_rejects_a_url_without_a_host(self) -> None:
        with pytest.raises(ValueError, match="must include a host"):
            resolve_endpoint("http:///path", default=self.DEFAULT)

    @pytest.mark.parametrize("value", ["", "   ", 7, [], {}])
    def test_rejects_a_non_string_configuration(self, value: object) -> None:
        with pytest.raises(ValueError, match="non-empty string"):
            resolve_endpoint(value, default=self.DEFAULT)

    def test_error_message_names_the_configuration_key(self) -> None:
        with pytest.raises(ValueError, match="'endpoint'"):
            resolve_endpoint(7, default=self.DEFAULT, key="endpoint")


class TestPluginPermissions:
    """Declaring what a plugin reaches, and the one rule the runtime enforces."""

    def _node(self, *, credentials: bool = False) -> NodeManifest:
        return NodeManifest(
            node_type="acme.a",
            display_name="A",
            required_credentials=(
                (CredentialRequirementSpec(name="acme.key"),) if credentials else ()
            ),
        )

    def test_declared_permissions_reach_the_manifest(self) -> None:
        manifest = capability_manifest(
            capability_id="acme",
            display_name="Acme",
            version="1.0.0",
            nodes=[self._node()],
            permissions=[PluginPermission.NETWORK, PluginPermission.FILESYSTEM],
        )

        assert manifest["permissions"] == ["network", "filesystem"]

    def test_permissions_default_to_none_declared(self) -> None:
        manifest = capability_manifest(
            capability_id="acme", display_name="Acme", version="1.0.0", nodes=[self._node()]
        )
        assert manifest["permissions"] == []

    def test_duplicates_are_collapsed(self) -> None:
        manifest = capability_manifest(
            capability_id="acme",
            display_name="Acme",
            version="1.0.0",
            nodes=[self._node()],
            permissions=["network", PluginPermission.NETWORK],
        )
        assert manifest["permissions"] == ["network"]

    def test_an_unknown_permission_is_rejected_at_authoring_time(self) -> None:
        with pytest.raises(ValueError, match="unknown plugin permission"):
            capability_manifest(
                capability_id="acme",
                display_name="Acme",
                version="1.0.0",
                nodes=[self._node()],
                permissions=["root"],
            )

    def test_credentials_require_the_credentials_permission(self) -> None:
        """The one permission that is genuinely enforced, checked while authoring."""
        with pytest.raises(ValueError, match="credentials"):
            capability_manifest(
                capability_id="acme",
                display_name="Acme",
                version="1.0.0",
                nodes=[self._node(credentials=True)],
            )

    def test_declaring_the_permission_allows_credential_requirements(self) -> None:
        manifest = capability_manifest(
            capability_id="acme",
            display_name="Acme",
            version="1.0.0",
            nodes=[self._node(credentials=True)],
            permissions=[PluginPermission.CREDENTIALS],
        )
        assert "credentials" in manifest["permissions"]


class TestEndpointObfuscationBypasses:
    """A loopback address written in a legacy encoding is still a loopback address.

    ``ipaddress.ip_address`` refuses these forms, but the network stack
    resolves them. Treating "not a canonical IP" as "must be a hostname" is
    the classic SSRF bypass, so the policy requires a hostname to look like
    one.
    """

    PUBLIC_DEFAULT = "https://api.example.com"

    @pytest.mark.parametrize(
        ("url", "label"),
        [
            ("http://2130706433", "decimal 127.0.0.1"),
            ("http://017700000001", "octal 127.0.0.1"),
            ("http://0177.0.0.1", "octal first octet"),
            ("http://0x7f.0.0.1", "hex first octet"),
            ("http://127.1", "short-form 127.0.0.1"),
            ("http://[::ffff:127.0.0.1]", "ipv6-mapped loopback"),
            ("http://evil.example.com@127.0.0.1", "userinfo confusion"),
            ("http://3232235521", "decimal 192.168.0.1"),
        ],
    )
    def test_encoded_internal_addresses_are_refused(self, url: str, label: str) -> None:
        with pytest.raises(ValueError, match="non-public host"):
            resolve_endpoint(url, default=self.PUBLIC_DEFAULT)

    @pytest.mark.parametrize(
        "url",
        [
            "https://api.example.com",
            "https://sub.example.co.uk",
            "http://api-1.internal.example.com",
            "https://xn--bcher-kva.example",
            "https://service.local.test",
        ],
    )
    def test_ordinary_hostnames_are_still_accepted(self, url: str) -> None:
        """The fix must not reject real names with digits or punycode."""
        assert resolve_endpoint(url, default=self.PUBLIC_DEFAULT) == url

    def test_an_operator_declared_encoded_host_is_still_allowed(self) -> None:
        """An explicit allowance is an explicit decision, whatever the form."""
        assert (
            resolve_endpoint(
                "http://2130706433",
                default=self.PUBLIC_DEFAULT,
                allowed_hosts=("2130706433",),
            )
            == "http://2130706433"
        )
