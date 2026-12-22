from pydantic import BaseModel, AwareDatetime


class Counts(BaseModel):
    workflows: int
    active_executions: int
    healthy_workers: int
    recent_succeeded: int
    recent_failed: int


class Overview(BaseModel):
    counts: Counts
    recent_execution_window_seconds: int
    as_of: AwareDatetime
