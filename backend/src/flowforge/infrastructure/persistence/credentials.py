"""SQLAlchemy-backed :class:`CredentialRepository` adapter.

Credentials hold secret material, so the payload is encrypted at rest with a
:class:`FernetSecretCipher` before it is written to the row and decrypted on
read; the database never sees plaintext. Masking happens only at the API
boundary. ``save`` is an upsert keyed on the credential id that refreshes
``updated_at``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import select

from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import CredentialRow

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from flowforge.infrastructure.secrets import FernetSecretCipher


def _deserialize_credential(row: CredentialRow, cipher: FernetSecretCipher) -> Credential:
    return Credential(
        credential_id=CredentialId(row.credential_id),
        name=row.name,
        credential_type=CredentialType(row.credential_type),
        payload=cipher.decrypt_payload(row.payload),
        created_at=ensure_utc(row.created_at),
        updated_at=ensure_utc(row.updated_at),
    )


class SqlCredentialRepository:
    """A SQLAlchemy-backed store of workflow credentials.

    Implements :class:`CredentialRepository`. ``list`` returns credentials in
    creation order; ``get`` and ``delete`` raise ``KeyError`` for unknown ids.
    Payloads are encrypted at rest with *cipher* and never logged.
    """

    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], cipher: FernetSecretCipher
    ) -> None:
        self._session_factory = session_factory
        self._cipher = cipher

    async def save(self, credential: Credential) -> None:
        """Upsert ``credential``; later versions replace earlier ones."""
        encrypted = self._cipher.encrypt_payload(credential.payload)
        async with self._session_factory() as session:
            row = await session.get(CredentialRow, credential.credential_id)
            if row is None:
                session.add(
                    CredentialRow(
                        credential_id=credential.credential_id,
                        name=credential.name,
                        credential_type=credential.credential_type.value,
                        payload=encrypted,
                        created_at=credential.created_at,
                        updated_at=credential.updated_at,
                    )
                )
            else:
                row.name = credential.name
                row.credential_type = credential.credential_type.value
                row.payload = encrypted
                row.updated_at = credential.updated_at
            await session.commit()

    async def get(self, credential_id: CredentialId) -> Credential:
        """Return the credential with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = await session.get(CredentialRow, credential_id)
        if row is None:
            raise KeyError(f"credential {credential_id} not found")
        return _deserialize_credential(row, self._cipher)

    async def delete(self, credential_id: CredentialId) -> None:
        """Remove the credential with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = await session.get(CredentialRow, credential_id)
            if row is None:
                raise KeyError(f"credential {credential_id} not found")
            await session.delete(row)
            await session.commit()

    async def list(self) -> Sequence[Credential]:
        """Return every stored credential, in creation order."""
        query = select(CredentialRow).order_by(
            CredentialRow.created_at.asc(), CredentialRow.credential_id.asc()
        )
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_credential(row, self._cipher) for row in rows)

    async def compare_and_swap_payload(
        self,
        credential_id: CredentialId,
        *,
        expected_access_token: str,
        payload: Mapping[str, str],
        updated_at: datetime,
    ) -> bool:
        """Replace payload/updated_at only if the stored access_token is unchanged.

        Known limitation: this checks and writes within one session rather
        than a single atomic ``UPDATE ... WHERE``, because ``access_token``
        lives inside the encrypted payload blob, not in its own column, so
        the database itself cannot compare it. It still closes the race
        within one process (no ``await`` intervenes between the read and the
        write here) and narrows it across processes to the length of one
        round trip; a fully race-proof multi-writer guarantee would need a
        dedicated, unencrypted access-token-hash column.
        """
        encrypted = self._cipher.encrypt_payload(payload)
        async with self._session_factory() as session:
            row = await session.get(CredentialRow, credential_id)
            if row is None:
                return False
            current_payload = self._cipher.decrypt_payload(row.payload)
            if current_payload.get("access_token") != expected_access_token:
                return False
            row.payload = encrypted
            row.updated_at = updated_at
            await session.commit()
            return True
