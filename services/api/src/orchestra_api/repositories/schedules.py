from uuid import UUID
from datetime import datetime
from orchestra_common.sql import Queries, Row
from ..schemas.schedules import Filters, History


class Schedules(Queries):
    async def get(self, org: UUID, id: UUID) -> Row | None:
        return await self.one(
            "select * from scheduling.schedules where organization_id=:org and id=:id",
            org=org,
            id=id,
        )

    async def read(
        self, org: UUID, id: UUID | None, f: Filters | History, key: list[str]
    ) -> list[Row]:
        params: Row = dict(org=org, n=f.limit + 1)
        where = ["organization_id=:org"]
        if isinstance(f, History):
            assert id
            table, stamp = "schedule_occurrences", "created_at"
            where.append("schedule_id=:schedule")
            params["schedule"] = id
            for label, op in (("start", ">="), ("to", "<")):
                if value := getattr(f, label):
                    where.append(f"scheduled_at {op} :{label}")
                    params[label] = value
            keys = ["status"]
        else:
            table, stamp = "schedules", "name"
            keys = ["enabled", "workflow_version_id", "schedule_type"]
            if f.archived is not None:
                where.append(
                    "archived_at is not null" if f.archived else "archived_at is null"
                )
        for k in keys:
            if getattr(f, k) is not None:
                where.append(f"{k}=:{k}")
                params[k] = getattr(f, k)
        if key:
            comparison = "<" if id else ">"
            where.append(f"({stamp},id){comparison}(:stamp,:last)")
            params.update(
                stamp=datetime.fromisoformat(key[0]) if id else key[0],
                last=UUID(key[1]),
            )
        order = "desc" if id else "asc"
        return await self.rows(
            f"select * from scheduling.{table} where {' and '.join(where)} order by {stamp} {order},id {order} limit :n",
            **params,
        )
