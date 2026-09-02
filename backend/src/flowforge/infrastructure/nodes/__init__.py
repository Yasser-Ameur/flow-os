"""Core node plugins shipped with FlowOS.

These are plain ``flowforge_sdk`` plugins: each class declares a manifest and
implements ``run``, so the entry-point registry can load them without any
special casing.
"""

from __future__ import annotations

from flowforge.infrastructure.nodes.condition import ConditionNode
from flowforge.infrastructure.nodes.constant import ConstantNode
from flowforge.infrastructure.nodes.delay import DelayNode
from flowforge.infrastructure.nodes.email_smtp import SmtpEmailNode
from flowforge.infrastructure.nodes.fail import FailNode
from flowforge.infrastructure.nodes.http_request import HttpRequestNode
from flowforge.infrastructure.nodes.noop import NoopNode
from flowforge.infrastructure.nodes.set import SetNode
from flowforge.infrastructure.nodes.template import TemplateNode

__all__ = [
    "ConditionNode",
    "ConstantNode",
    "DelayNode",
    "FailNode",
    "HttpRequestNode",
    "NoopNode",
    "SetNode",
    "SmtpEmailNode",
    "TemplateNode",
]
