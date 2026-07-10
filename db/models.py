from typing import Optional
from sqlmodel import Field, SQLModel, create_engine, Session
from sqlalchemy import Column
from sqlalchemy.dialects.postgresql import JSONB
import uuid

class Job(SQLModel, table=True):
    id: str = Field(default_factory=lambda: str(
        uuid.uuid4()), primary_key=True)
    priority: int
    payload: dict = Field(sa_column= Column(JSONB))
    status: str = "pending"
    processed_at: Optional[float] = Field(default=None, nullable=True)
    attempts: int = 0
    max_attempts: int = 3 