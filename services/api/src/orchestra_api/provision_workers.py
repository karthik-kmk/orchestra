"""Install deployment credentials through the identity owner, without rotating or reviving them."""

import asyncio
from orchestra_common.health import load
import os
from uuid import UUID
from sqlalchemy.ext.asyncio import AsyncSession
from orchestra_common.config import Database
from .repositories.identity import Repository, engine
from .models.identity import Organization, Credential
from .security import digest
from .services.user_service import WORKER


async def provision() -> None:
    db = engine(load(Database))
    try:
        async with AsyncSession(db) as session, session.begin():
            repo = Repository(session)
            await repo.bootstrap_lock()
            org = await repo.organization(lock=True)
            if not org:
                org = Organization(slug="default", name="Orchestra")
                session.add(org)
                await session.flush()
            for var, namespace in [
                ("ENGINE_TOKEN", ""),
                ("STANDARD_TOKEN", "builtin"),
                ("DEMO_TOKEN", "demo"),
            ]:
                identifier, secret = os.environ[var].split(".")
                if len(secret) < 32:
                    raise ValueError("Short credential")
                cid = UUID(identifier)
                previous = await repo.credential(cid, org.id)
                if previous:
                    if (
                        previous.revoked_at
                        or previous.secret_hash != digest(secret)
                        or previous.name != "deployment-" + str(cid)
                    ):
                        raise ValueError("Credential mismatch or revoked")
                    continue
                session.add(
                    Credential(
                        id=cid,
                        organization_id=org.id,
                        name="deployment-" + str(cid),
                        secret_hash=digest(secret),
                        principal_type="WORKER" if namespace else "SERVICE",
                        allowed_namespaces=[namespace] if namespace else [],
                        scopes=sorted(WORKER)
                        if namespace
                        else ["credentials:introspect"],
                    )
                )
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(provision())
