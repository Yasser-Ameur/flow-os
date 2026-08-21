"""Language-neutral advanced graph authoring contracts.

These values mirror the additive workflow JSON fields accepted by the host.
They deliberately describe graph semantics without importing backend domain
types, so editors and SDK tooling can validate definitions independently.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from flowforge_contracts._wire import as_int, as_mapping, as_str, strenum_from_wire

if TYPE_CHECKING:
    from collections.abc import Mapping

MAX_LOOP_ITERATIONS = 1000


class JoinPolicy(StrEnum):
    """Required active incoming routes for a node to run."""

    ALL = "all"
    ANY = "any"
    QUORUM = "quorum"


class InputAggregation(StrEnum):
    """Deterministic aggregation for colliding named target inputs."""

    LIST = "list"


class LoopExhaustion(StrEnum):
    """What reaching the iteration bound without converging means."""

    CONTINUE = "continue"
    FAIL = "fail"


@dataclass(frozen=True, slots=True)
class LoopContract:
    """A bounded feedback edge; the initial body pass counts as iteration one."""

    max_iterations: int
    on_exhaustion: LoopExhaustion = LoopExhaustion.CONTINUE

    def __post_init__(self) -> None:
        if not 1 <= self.max_iterations <= MAX_LOOP_ITERATIONS:
            raise ValueError(f"max_iterations must be within [1, {MAX_LOOP_ITERATIONS}]")
        if not isinstance(self.on_exhaustion, LoopExhaustion):
            raise ValueError("on_exhaustion must be a LoopExhaustion member")

    def to_mapping(self) -> dict[str, object]:
        return {
            "max_iterations": self.max_iterations,
            "on_exhaustion": self.on_exhaustion.value,
        }

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> LoopContract:
        value = as_int(mapping.get("max_iterations"), field="max_iterations")
        if value is None:
            raise ValueError("max_iterations is required")
        # Payloads written before the policy existed carry the old behaviour.
        raw = mapping.get("on_exhaustion", LoopExhaustion.CONTINUE.value)
        if not isinstance(raw, str):
            raise ValueError(f"invalid on_exhaustion: {raw!r}")
        try:
            exhaustion = LoopExhaustion(raw)
        except ValueError as exc:
            raise ValueError(f"invalid on_exhaustion: {raw!r}") from exc
        return cls(max_iterations=value, on_exhaustion=exhaustion)


@dataclass(frozen=True, slots=True)
class GraphNodeContract:
    """Join-related fields on a workflow node."""

    join_policy: JoinPolicy = JoinPolicy.ALL
    join_threshold: int | None = None

    def __post_init__(self) -> None:
        if self.join_policy is JoinPolicy.QUORUM:
            if self.join_threshold is None or self.join_threshold < 1:
                raise ValueError("quorum join requires join_threshold >= 1")
        elif self.join_threshold is not None:
            raise ValueError("join_threshold is only valid for quorum joins")

    def to_mapping(self) -> dict[str, object]:
        data: dict[str, object] = {"join_policy": self.join_policy.value}
        if self.join_threshold is not None:
            data["join_threshold"] = self.join_threshold
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> GraphNodeContract:
        return cls(
            join_policy=strenum_from_wire(
                JoinPolicy, mapping.get("join_policy", JoinPolicy.ALL.value)
            ),
            join_threshold=as_int(mapping.get("join_threshold"), field="join_threshold"),
        )


@dataclass(frozen=True, slots=True)
class GraphEdgeContract:
    """Routing fields on a workflow edge.

    ``data_key`` selects from the source output. ``input_key`` independently
    names the destination port; when absent, hosts use the source node id for
    backwards compatibility.
    """

    condition: str | None = None
    data_key: str | None = None
    input_key: str | None = None
    aggregation: InputAggregation | None = None
    loop: LoopContract | None = None

    def to_mapping(self) -> dict[str, object]:
        data: dict[str, object] = {}
        if self.condition is not None:
            data["condition"] = self.condition
        if self.data_key is not None:
            data["data_key"] = self.data_key
        if self.input_key is not None:
            data["input_key"] = self.input_key
        if self.aggregation is not None:
            data["aggregation"] = self.aggregation.value
        if self.loop is not None:
            data["loop"] = self.loop.to_mapping()
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> GraphEdgeContract:
        raw_loop = as_mapping(mapping.get("loop"), field="loop")
        raw_aggregation = mapping.get("aggregation")
        return cls(
            condition=as_str(mapping.get("condition"), field="condition"),
            data_key=as_str(mapping.get("data_key"), field="data_key"),
            input_key=as_str(mapping.get("input_key"), field="input_key"),
            aggregation=(
                strenum_from_wire(InputAggregation, raw_aggregation)
                if raw_aggregation is not None
                else None
            ),
            loop=LoopContract.from_mapping(raw_loop) if raw_loop is not None else None,
        )
