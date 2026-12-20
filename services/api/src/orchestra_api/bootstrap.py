import asyncio
import os
from getpass import getpass

from orchestra_common.config import Database
from orchestra_common.health import load
from pydantic import SecretStr
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from .repositories.identity import Repository, engine
from .schemas.identity import UserCreate
from .services.auth_service import provision


async def main() -> None:
    data = UserCreate(
        email=os.getenv("ADMIN_EMAIL") or input("Admin email: "),
        display_name="Administrator",
        role="ADMIN",
        password=SecretStr(
            os.getenv("ADMIN_PASSWORD") or getpass("Admin password (12+ characters): ")
        ),
    )
    db = engine(load(Database))
    try:
        async with AsyncSession(db) as session, session.begin():
            await provision(Repository(session), data)
    finally:
        await db.dispose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (ValueError, SQLAlchemyError, OSError):
        raise SystemExit(
            "Provisioning failed. Check migrations, account, email and password policy."
        ) from None
    print("Administrator provisioned or already present.")
