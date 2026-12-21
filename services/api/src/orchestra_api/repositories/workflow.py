from uuid import UUID
from sqlalchemy import select, func, tuple_, or_
from sqlalchemy.ext.asyncio import AsyncSession
from ..models.catalog import Workflow, Draft, Published
from ..schemas.workflow import Search


class Workflows:
    def __init__(self, db: AsyncSession, org: UUID):
        self.db = db
        self.org = org

    async def workflow(self, id: UUID, lock: bool = False) -> Workflow | None:
        q = select(Workflow).filter_by(id=id, organization_id=self.org)
        return (await self.db.scalars(q.with_for_update() if lock else q)).one_or_none()

    async def draft(self, id: UUID, lock: bool = False) -> Draft | None:
        q = select(Draft).filter_by(workflow_id=id, organization_id=self.org)
        return (await self.db.scalars(q.with_for_update() if lock else q)).one_or_none()

    async def latest(self, id: UUID) -> int | None:
        return (
            await self.db.scalars(
                select(func.max(Published.version)).where(
                    Published.workflow_id == id, Published.organization_id == self.org
                )
            )
        ).one()

    async def listing(
        self, f: Search, key: list[str]
    ) -> list[tuple[Workflow, int | None]]:
        latest = (
            select(func.max(Published.version))
            .where(
                Published.workflow_id == Workflow.id,
                Published.organization_id == self.org,
            )
            .scalar_subquery()
        )
        q = select(Workflow, latest).where(Workflow.organization_id == self.org)
        if f.archived is not None:
            q = q.where(
                Workflow.archived_at.is_not(None)
                if f.archived
                else Workflow.archived_at.is_(None)
            )
        if f.search:
            q = q.where(
                or_(
                    Workflow.name.icontains(f.search, autoescape=True),
                    Workflow.description.icontains(f.search, autoescape=True),
                )
            )
        if key:
            q = q.where(tuple_(Workflow.name, Workflow.id) > (key[0], UUID(key[1])))
        return [
            (w, v)
            for w, v in await self.db.execute(
                q.order_by(Workflow.name, Workflow.id).limit(f.limit + 1)
            )
        ]

    async def versions(
        self, id: UUID, limit: int, key: list[str], version: int | None = None
    ) -> list[Published]:
        q = select(Published).filter_by(organization_id=self.org, workflow_id=id)
        if version is not None:
            q = q.where(Published.version == version)
        if key:
            q = q.where(Published.version < int(key[0]))
        return list(
            await self.db.scalars(q.order_by(Published.version.desc()).limit(limit + 1))
        )
