"""SQLAlchemy-backed adapters for the application persistence ports.

Each module here implements one port from :mod:`flowforge.application.ports`
on top of the ORM rows in :mod:`flowforge.infrastructure.models`. Mapping
between rows and the immutable domain objects happens in these adapters only;
the domain and application layers remain unaware of the database.
"""

from flowforge.infrastructure.persistence.audit import SqlAuditLogRepository
from flowforge.infrastructure.persistence.checkpoints import SqlCheckpointStore
from flowforge.infrastructure.persistence.credentials import SqlCredentialRepository
from flowforge.infrastructure.persistence.executions import SqlExecutionRepository
from flowforge.infrastructure.persistence.schedules import SqlScheduleRepository
from flowforge.infrastructure.persistence.users import SqlUserRepository
from flowforge.infrastructure.persistence.workflows import SqlWorkflowRepository

__all__ = [
    "SqlAuditLogRepository",
    "SqlCheckpointStore",
    "SqlCredentialRepository",
    "SqlExecutionRepository",
    "SqlScheduleRepository",
    "SqlUserRepository",
    "SqlWorkflowRepository",
]
