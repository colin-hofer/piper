from pydantic import BaseModel, Field
from uuid import uuid4

DATABASE_URL = "postgres://colin:1234@localhost:5432/piper"

class Config(BaseModel):
    id: str = Field(default_factory=lambda: uuid4().hex)
    database_url: str = DATABASE_URL
    concurrency: int = 10
    timeout: int = 120
    error_threshold: int = 5
    auth_expiration: int = 60  