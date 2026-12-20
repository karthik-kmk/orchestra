from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    EmailStr,
    Field,
    SecretStr,
    StrictBool,
    StringConstraints,
    field_validator,
    model_validator,
)

type Role = Literal["ADMIN", "DEVELOPER", "OPERATOR"]
type Principal = Literal["WORKER", "SERVICE"]
Name = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)
]
Password = Annotated[SecretStr, Field(min_length=12, max_length=256)]
Namespace = Annotated[
    str, Field(pattern=r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$", max_length=120)
]


class Write(BaseModel):
    model_config = ConfigDict(extra="forbid")


class LoginRequest(Write):
    email: EmailStr
    password: SecretStr = Field(min_length=1, max_length=256)

    @field_validator("email")
    @classmethod
    def normalize(cls, v: str) -> str:
        return v.strip().lower()


class UserCreate(LoginRequest):
    password: Password
    display_name: Name
    role: Role
    active: StrictBool = True


class UserPatch(Write):
    display_name: Name | None = None
    role: Role | None = None
    is_active: StrictBool | None = None
    password: Password | None = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        if not self.model_fields_set or any(
            getattr(self, k) is None for k in self.model_fields_set
        ):
            raise ValueError("Non-null updates required")
        return self


class Read(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class User(Read):
    id: UUID
    email: str
    display_name: str
    role: Role
    is_active: bool
    created_at: datetime
    updated_at: datetime


class AuthResponse(Read):
    access_token: str
    expires_in: int
    token_type: Literal["Bearer"] = "Bearer"
    user: User


class CredentialCreate(Write):
    name: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=150)
    ]
    principal_type: Principal
    scopes: list[str] = Field(min_length=1, max_length=30)
    allowed_namespaces: list[Namespace] = Field(default_factory=list, max_length=50)
    expires_at: AwareDatetime | None = None


class ServiceCredential(Read):
    id: UUID
    name: str
    principal_type: Principal
    scopes: list[str]
    allowed_namespaces: list[str]
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None
    last_used_at: datetime | None


class CredentialCreated(ServiceCredential):
    token: str


class Inspect(Write):
    token: SecretStr = Field(max_length=512)
    required_scope: str = Field(default="", max_length=100)


class Inspection(Read):
    active: bool
    credential_id: UUID | None = None
    organization_id: UUID | None = None
    principal_type: Principal | None = None
    scopes: list[str] | None = None
    allowed_namespaces: list[str] | None = None


class AuditLog(Read):
    id: Annotated[str, BeforeValidator(str)]
    actor_user_id: UUID | None
    actor_credential_id: UUID | None
    action: str
    resource_type: str
    resource_id: UUID | None
    outcome: str
    correlation_id: UUID | None
    details: dict[str, object]
    created_at: datetime


class Page[T](BaseModel):
    items: list[T]
    next_cursor: str | None
    has_more: bool


class Listing(Write):
    limit: int = Field(default=25, ge=1, le=100)
    cursor: str | None = None


class Users(Listing):
    role: Role | None = None
    active: bool | None = None
    search: str | None = Field(default=None, max_length=320)


class Credentials(Listing):
    principal_type: Principal | None = None
    active: bool | None = None


class History(Listing):
    action: str | None = None
    actor_id: UUID | None = None
    resource_type: str | None = None
    start: AwareDatetime | None = Field(None, alias="from")
    to: AwareDatetime | None = None
