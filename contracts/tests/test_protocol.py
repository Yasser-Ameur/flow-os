"""Tests for the plugin protocol message types."""

from __future__ import annotations

import pytest

from flowforge_contracts.artifact import Artifact, ArtifactKind
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    FEATURE_EXECUTION_CONTEXT,
    MAX_MESSAGE_SIZE_BYTES,
    PROTOCOL_VERSION,
    RUNTIME_FEATURES,
    CancelRequest,
    CancelResult,
    CapabilityDescriptor,
    ErrorCode,
    ErrorResponse,
    ExecuteRequest,
    ExecuteResult,
    ExecutionStatus,
    HandshakeResult,
    Heartbeat,
    JsonRpcNotification,
    JsonRpcRequest,
    JsonRpcResponse,
    NotificationType,
    ProtocolCapabilities,
    ProtocolErrorCode,
    RpcMethod,
    ValidateRequest,
    ValidateResult,
    is_protocol_compatible,
    parse_protocol_version,
)


def _manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id="mini.google",
        namespace="mini.google",
        display_name="Google",
        version="1.0.0",
        nodes=(NodeContract(node_type="mini.google.search", display_name="Search"),),
    )


class TestProtocolConstants:
    def test_version(self) -> None:
        assert PROTOCOL_VERSION == "1.0"

    def test_max_message_size(self) -> None:
        assert MAX_MESSAGE_SIZE_BYTES == 10 * 1024 * 1024

    def test_rpc_methods(self) -> None:
        assert RpcMethod.INITIALIZE.value == "initialize"
        assert RpcMethod.EXECUTE.value == "execute"
        assert RpcMethod.CANCEL.value == "cancel"
        assert RpcMethod.SHUTDOWN.value == "shutdown"

    def test_notification_types(self) -> None:
        assert NotificationType.PROGRESS.value == "progress"
        assert NotificationType.COMPLETION.value == "completion"

    def test_protocol_error_codes_are_reserved_range(self) -> None:
        assert ProtocolErrorCode.CONTRACT_VIOLATION.value == -32099
        assert ProtocolErrorCode.UNSUPPORTED_VERSION.value == -32094

    def test_error_code_mirrors_protocol_codes(self) -> None:
        assert ErrorCode.CANCELLED.value == ProtocolErrorCode.CANCELLED.value


class TestProtocolCapabilities:
    def test_defaults_describe_this_implementation(self) -> None:
        caps = ProtocolCapabilities()
        assert caps.protocol_version == PROTOCOL_VERSION
        assert caps.features == RUNTIME_FEATURES
        assert caps.supports(FEATURE_EXECUTION_CONTEXT)
        assert caps.max_message_size_bytes == MAX_MESSAGE_SIZE_BYTES

    def test_parsed_capabilities_only_report_advertised_features(self) -> None:
        """An absent feature must always read as unsupported, never as the default."""
        caps = ProtocolCapabilities.from_mapping({"protocol_version": PROTOCOL_VERSION})
        assert caps.features == ()
        assert not caps.supports(FEATURE_EXECUTION_CONTEXT)

    def test_blank_version_rejected(self) -> None:
        with pytest.raises(ValueError, match="protocol_version"):
            ProtocolCapabilities(protocol_version="  ")

    def test_small_max_message_rejected(self) -> None:
        with pytest.raises(ValueError, match="max_message_size_bytes"):
            ProtocolCapabilities(max_message_size_bytes=100)

    def test_features_coerced_to_tuple(self) -> None:
        caps = ProtocolCapabilities(features=["a", "b"])
        assert caps.features == ("a", "b")

    def test_round_trip(self) -> None:
        caps = ProtocolCapabilities(
            protocol_version="1.1", features=("x",), max_message_size_bytes=2048
        )
        assert ProtocolCapabilities.from_mapping(caps.to_mapping()) == caps

    def test_from_mapping_defaults(self) -> None:
        caps = ProtocolCapabilities.from_mapping({})
        assert caps.protocol_version == PROTOCOL_VERSION
        assert caps.max_message_size_bytes == MAX_MESSAGE_SIZE_BYTES


class TestHandshakeResult:
    def test_ok_when_full(self) -> None:
        result = HandshakeResult(capabilities=ProtocolCapabilities(), manifest=_manifest())
        assert result.ok

    def test_not_ok_when_error(self) -> None:
        assert HandshakeResult(error="boom").ok is False

    def test_not_ok_when_partial(self) -> None:
        assert HandshakeResult(capabilities=ProtocolCapabilities()).ok is False

    def test_round_trip_success(self) -> None:
        result = HandshakeResult(capabilities=ProtocolCapabilities(), manifest=_manifest())
        assert HandshakeResult.from_mapping(result.to_mapping()) == result

    def test_round_trip_error(self) -> None:
        result = HandshakeResult(error="no can do")
        assert HandshakeResult.from_mapping(result.to_mapping()) == result

    def test_from_mapping_rejects_bad_capabilities(self) -> None:
        with pytest.raises(ValueError, match="must be an object"):
            HandshakeResult.from_mapping({"capabilities": "nope"})


class TestCapabilityDescriptor:
    def test_blank_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="name"):
            CapabilityDescriptor(name="")

    def test_round_trip(self) -> None:
        descriptor = CapabilityDescriptor(name="search", implementation="mini.google.search")
        assert CapabilityDescriptor.from_mapping(descriptor.to_mapping()) == descriptor

    def test_from_mapping_defaults(self) -> None:
        descriptor = CapabilityDescriptor.from_mapping({"name": "search"})
        assert descriptor.implementation == ""


class TestExecuteRequest:
    def test_blank_node_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="node_type"):
            ExecuteRequest(node_type=" ")

    def test_non_positive_timeout_rejected(self) -> None:
        with pytest.raises(ValueError, match="request_timeout"):
            ExecuteRequest(node_type="a.b", request_timeout=0)

    def test_mappings_frozen(self) -> None:
        request = ExecuteRequest(node_type="a.b", inputs={"x": 1})
        with pytest.raises(TypeError):
            request.inputs["x"] = 2  # type: ignore[index]

    def test_defaults(self) -> None:
        request = ExecuteRequest(node_type="a.b")
        assert request.execution_id == ""
        assert request.inputs == {}
        assert request.config == {}
        assert request.credentials == {}
        assert request.request_timeout is None
        assert request.trace_id is None

    def test_round_trip_full(self) -> None:
        request = ExecuteRequest(
            node_type="a.b",
            inputs={"q": "x"},
            execution_id="exec-1",
            config={"retries": 2},
            credentials={"api_key": {"value": "s3cret"}},
            request_timeout=30.0,
            trace_id="trace-1",
        )
        assert ExecuteRequest.from_mapping(request.to_mapping()) == request

    def test_round_trip_minimal(self) -> None:
        request = ExecuteRequest(node_type="a.b")
        assert ExecuteRequest.from_mapping(request.to_mapping()) == request

    def test_from_mapping_rejects_string_timeout(self) -> None:
        mapping = ExecuteRequest(node_type="a.b").to_mapping()
        mapping["request_timeout"] = "30"
        with pytest.raises(ValueError, match="number"):
            ExecuteRequest.from_mapping(mapping)

    def test_from_mapping_rejects_bool_timeout(self) -> None:
        mapping = ExecuteRequest(node_type="a.b").to_mapping()
        mapping["request_timeout"] = True
        with pytest.raises(ValueError, match="number"):
            ExecuteRequest.from_mapping(mapping)


class TestExecuteResult:
    def test_blank_execution_id_rejected(self) -> None:
        with pytest.raises(ValueError, match="execution_id"):
            ExecuteResult(execution_id="")

    def test_defaults(self) -> None:
        result = ExecuteResult(execution_id="e1")
        assert result.status is ExecutionStatus.COMPLETED
        assert result.sync is False
        assert result.outputs == {}
        assert result.artifacts == ()
        assert result.error_code is None
        assert result.error is None

    def test_ok_when_completed(self) -> None:
        assert ExecuteResult(execution_id="e1").ok
        failed = ExecuteResult(execution_id="e1", status=ExecutionStatus.FAILED, error="boom")
        assert failed.ok is False
        code_failed = ExecuteResult(execution_id="e1", error_code=ErrorCode.INTERNAL, error="boom")
        assert code_failed.ok is False

    def test_round_trip_full(self) -> None:
        result = ExecuteResult(
            execution_id="e1",
            status=ExecutionStatus.COMPLETED,
            sync=True,
            outputs={"result": 3},
            artifacts=(Artifact(name="out.csv", kind=ArtifactKind.CSV, mime_type="text/csv"),),
            error_code=ErrorCode.TIMEOUT,
            error="slow",
            extra={"elapsed_ms": 12},
        )
        restored = ExecuteResult.from_mapping(result.to_mapping())
        assert restored == result
        assert restored.extra == {"elapsed_ms": 12}
        assert restored.artifacts[0].name == "out.csv"

    def test_round_trip_minimal(self) -> None:
        result = ExecuteResult(execution_id="e1")
        assert ExecuteResult.from_mapping(result.to_mapping()) == result

    def test_from_mapping_rejects_bad_sync(self) -> None:
        mapping = ExecuteResult(execution_id="e1").to_mapping()
        mapping["sync"] = "yes"
        with pytest.raises(ValueError, match="boolean"):
            ExecuteResult.from_mapping(mapping)

    def test_from_mapping_rejects_bad_artifact(self) -> None:
        mapping = ExecuteResult(execution_id="e1").to_mapping()
        mapping["artifacts"] = ["not-an-object"]
        with pytest.raises(ValueError, match="must be an object"):
            ExecuteResult.from_mapping(mapping)

    def test_from_mapping_rejects_bad_status(self) -> None:
        mapping = ExecuteResult(execution_id="e1").to_mapping()
        mapping["status"] = "wibble"
        with pytest.raises(ValueError, match="ExecutionStatus"):
            ExecuteResult.from_mapping(mapping)

    def test_to_mapping_omits_optional_fields(self) -> None:
        mapping = ExecuteResult(execution_id="e1").to_mapping()
        assert "artifacts" not in mapping
        assert "error_code" not in mapping
        assert "error" not in mapping


class TestCancelRequestAndResult:
    def test_blank_execution_id_rejected(self) -> None:
        with pytest.raises(ValueError, match="execution_id"):
            CancelRequest(execution_id="")

    def test_cancel_round_trip(self) -> None:
        request = CancelRequest(execution_id="e1")
        assert CancelRequest.from_mapping(request.to_mapping()) == request

    def test_cancel_result_round_trip(self) -> None:
        result = CancelResult(execution_id="e1")
        assert CancelResult.from_mapping(result.to_mapping()) == result

    def test_cancel_result_default_status(self) -> None:
        assert CancelResult.from_mapping({"execution_id": "e1"}).status is ExecutionStatus.CANCELLED

    def test_cancel_result_rejects_bad_status(self) -> None:
        with pytest.raises(ValueError, match="ExecutionStatus"):
            CancelResult.from_mapping({"execution_id": "e1", "status": "nope"})

    def test_cancel_result_blank_rejected(self) -> None:
        with pytest.raises(ValueError, match="execution_id"):
            CancelResult(execution_id="")


class TestValidate:
    def test_validate_request_blank_rejected(self) -> None:
        with pytest.raises(ValueError, match="node_type"):
            ValidateRequest(node_type="")

    def test_validate_request_round_trip(self) -> None:
        request = ValidateRequest(node_type="a.b", inputs={"x": 1}, config={"y": 2})
        assert ValidateRequest.from_mapping(request.to_mapping()) == request

    def test_validate_result_blank_rejected(self) -> None:
        with pytest.raises(ValueError, match="node_type"):
            ValidateResult(node_type="")

    def test_validate_result_defaults(self) -> None:
        result = ValidateResult(node_type="a.b")
        assert result.valid is True
        assert result.errors == ()

    def test_validate_result_round_trip(self) -> None:
        result = ValidateResult(node_type="a.b", valid=False, errors=({"path": "x", "msg": "no"},))
        assert ValidateResult.from_mapping(result.to_mapping()) == result

    def test_validate_result_rejects_bad_valid(self) -> None:
        mapping = ValidateResult(node_type="a.b").to_mapping()
        mapping["valid"] = "yes"
        with pytest.raises(ValueError, match="boolean"):
            ValidateResult.from_mapping(mapping)

    def test_validate_result_rejects_bad_errors(self) -> None:
        mapping = ValidateResult(node_type="a.b").to_mapping()
        mapping["errors"] = ["nope"]
        with pytest.raises(ValueError, match="must be an object"):
            ValidateResult.from_mapping(mapping)


class TestHeartbeat:
    def test_non_positive_timestamp_rejected(self) -> None:
        with pytest.raises(ValueError, match="timestamp"):
            Heartbeat(timestamp=0)

    def test_round_trip(self) -> None:
        heartbeat = Heartbeat(timestamp=1234.5, payload={"load": 0.1})
        assert Heartbeat.from_mapping(heartbeat.to_mapping()) == heartbeat

    def test_round_trip_minimal(self) -> None:
        heartbeat = Heartbeat(timestamp=1.0)
        assert Heartbeat.from_mapping(heartbeat.to_mapping()) == heartbeat

    def test_from_mapping_rejects_bool_timestamp(self) -> None:
        with pytest.raises(ValueError, match="number"):
            Heartbeat.from_mapping({"timestamp": True})

    def test_from_mapping_rejects_string_timestamp(self) -> None:
        with pytest.raises(ValueError, match="number"):
            Heartbeat.from_mapping({"timestamp": "1"})


class TestErrorResponse:
    def test_blank_message_rejected(self) -> None:
        with pytest.raises(ValueError, match="message"):
            ErrorResponse(id="1", code=ErrorCode.INTERNAL, message="")

    def test_round_trip_with_data(self) -> None:
        response = ErrorResponse(id="1", code=ErrorCode.TIMEOUT, message="slow", data={"ctx": 1})
        assert ErrorResponse.from_mapping(response.to_mapping()) == response

    def test_round_trip_without_data(self) -> None:
        response = ErrorResponse(id="1", code=ErrorCode.INTERNAL, message="boom")
        assert ErrorResponse.from_mapping(response.to_mapping()) == response

    def test_from_mapping_rejects_missing_error_object(self) -> None:
        with pytest.raises(ValueError, match="object"):
            ErrorResponse.from_mapping({"id": "1"})


class TestJsonRpcMessages:
    def test_request_blank_id_rejected(self) -> None:
        with pytest.raises(ValueError, match="id"):
            JsonRpcRequest(method=RpcMethod.EXECUTE, id="")

    def test_request_round_trip(self) -> None:
        request = JsonRpcRequest(method=RpcMethod.EXECUTE, id="7", params={"node_type": "a.b"})
        assert JsonRpcRequest.from_mapping(request.to_mapping()) == request

    def test_request_rejects_bad_method(self) -> None:
        with pytest.raises(ValueError, match="RpcMethod"):
            JsonRpcRequest.from_mapping({"method": "wibble", "id": "1"})

    def test_notification_round_trip(self) -> None:
        notification = JsonRpcNotification(type=NotificationType.PROGRESS, params={"done": 1})
        assert JsonRpcNotification.from_mapping(notification.to_mapping()) == notification

    def test_notification_params_default_empty(self) -> None:
        notification = JsonRpcNotification.from_mapping({"type": "log"})
        assert notification.params == {}

    def test_notification_rejects_bad_type(self) -> None:
        with pytest.raises(ValueError, match="NotificationType"):
            JsonRpcNotification.from_mapping({"type": "wibble"})

    def test_response_blank_id_rejected(self) -> None:
        with pytest.raises(ValueError, match="id"):
            JsonRpcResponse(id="", result=1)

    def test_response_result_and_error_mutually_exclusive(self) -> None:
        with pytest.raises(ValueError, match="mutually exclusive"):
            JsonRpcResponse(
                id="1",
                result=1,
                error=ErrorResponse(id="1", code=ErrorCode.INTERNAL, message="x"),
            )

    def test_response_ok(self) -> None:
        response = JsonRpcResponse(id="1", result={"ok": True})
        assert response.ok
        assert response.to_mapping() == {"id": "1", "result": {"ok": True}}

    def test_response_round_trip_result(self) -> None:
        response = JsonRpcResponse(id="1", result={"ok": True})
        assert JsonRpcResponse.from_mapping(response.to_mapping()) == response

    def test_response_round_trip_error(self) -> None:
        response = JsonRpcResponse(
            id="1", error=ErrorResponse(id="1", code=ErrorCode.CANCELLED, message="x")
        )
        assert JsonRpcResponse.from_mapping(response.to_mapping()) == response
        assert response.ok is False


class TestProtocolVersioning:
    """Version checks are major-locked, minor-forward, and fail closed."""

    @pytest.mark.parametrize(
        ("value", "expected"), [("1.0", (1, 0)), ("2.13", (2, 13)), (" 1.4 ", (1, 4))]
    )
    def test_parses_a_dotted_pair(self, value: str, expected: tuple[int, int]) -> None:
        assert parse_protocol_version(value) == expected

    @pytest.mark.parametrize("value", ["1", "1.2.3", "", "x.y", "1.x", "-1.0", "1.-2"])
    def test_rejects_malformed_versions(self, value: str) -> None:
        with pytest.raises(ValueError, match="protocol version"):
            parse_protocol_version(value)

    @pytest.mark.parametrize("offered", ["1.0", "1.1", "1.20"])
    def test_same_major_and_at_least_the_required_minor_is_compatible(self, offered: str) -> None:
        assert is_protocol_compatible(offered, minimum="1.0")

    def test_an_older_minor_is_incompatible(self) -> None:
        assert not is_protocol_compatible("1.0", minimum="1.5")

    @pytest.mark.parametrize("offered", ["2.0", "0.9"])
    def test_a_different_major_is_incompatible(self, offered: str) -> None:
        """A major bump is a breaking change in either direction."""
        assert not is_protocol_compatible(offered, minimum="1.0")

    @pytest.mark.parametrize("offered", ["", "one.two", "1", "1.2.3"])
    def test_an_unparseable_version_is_incompatible(self, offered: str) -> None:
        """Version checking fails closed rather than assuming compatibility."""
        assert not is_protocol_compatible(offered)

    def test_an_unparseable_minimum_is_incompatible(self) -> None:
        assert not is_protocol_compatible(PROTOCOL_VERSION, minimum="nonsense")

    def test_this_implementation_satisfies_its_own_version(self) -> None:
        assert is_protocol_compatible(PROTOCOL_VERSION)


class TestExecuteRequestContext:
    """The execution context an out-of-process node needs to behave identically."""

    def test_context_fields_round_trip(self) -> None:
        request = ExecuteRequest(
            node_type="acme.a",
            execution_id="e1",
            workflow_id="w1",
            node_id="n1",
            node_name="First",
            attempt=4,
            workflow_inputs={"k": "v"},
            correlation_id="e1:n1",
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        )

        assert ExecuteRequest.from_mapping(request.to_mapping()) == request

    def test_context_fields_are_optional_on_the_wire(self) -> None:
        """An older host omits them; the plugin must still parse the request."""
        request = ExecuteRequest.from_mapping({"node_type": "acme.a"})

        assert request.workflow_id is None
        assert request.node_id is None
        assert request.attempt == 1
        assert request.workflow_inputs == {}
        assert request.correlation_id is None

    def test_unset_context_fields_are_omitted_from_the_wire(self) -> None:
        """Keeps the envelope small and old plugins free of unknown keys."""
        wire = ExecuteRequest(node_type="acme.a").to_mapping()

        for key in ("workflow_id", "node_id", "node_name", "attempt", "correlation_id"):
            assert key not in wire

    def test_attempt_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="attempt"):
            ExecuteRequest(node_type="acme.a", attempt=0)

    def test_a_workflow_id_is_not_a_trace_id(self) -> None:
        """They are separate fields and neither defaults from the other."""
        request = ExecuteRequest(node_type="acme.a", workflow_id="w1")

        assert request.trace_id is None
        assert request.to_mapping()["workflow_id"] == "w1"
