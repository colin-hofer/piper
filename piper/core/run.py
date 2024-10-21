import uuid
from pydantic import Field
from typing import TYPE_CHECKING, Optional, List
from datetime import datetime
from ..models import PiperLog, PiperBase
from ..database import PostgresDB
from ..logger import LOGGER
from ..http import HTTPClient

if TYPE_CHECKING:
    from .pipeline import Pipeline


class Config(PiperBase):
    db_url: str = None
    created_at: datetime = Field(default_factory=datetime.now)
    concurrency: int = 5
    rate_limit_per_second: int = 10
    raise_errors: bool = False
    lock_pipeline: bool = False
    tasks: List[str] = None
    
    username: str = None
    api_key: str = None
    password: str = None
    base_url: str = None
    

class Run(PiperLog):
    __tablename__ = "logs.pipeline_run"
    log_type: str = "MAIN"
    errors: int = 0
    _pipeline: "Pipeline" 
    token: str = Field(default=None, exclude=True)
    headers: dict = Field(default=None, exclude=True)
    cookies: dict = Field(default=None, exclude=True)
    config: Config = Field(default_factory=Config, exclude=True)
    
    db: Optional["PostgresDB"] = Field(default=None, exclude=True)
    http: Optional["HTTPClient"] = Field(default=None, exclude=True)
    
    def model_post_init(self, __context):
        if self.http is None:
            self.http = HTTPClient(self)
        if self.config.db_url:
            self.db = PostgresDB(self.config.db_url, self)
        self.log()
        return super().model_post_init(__context)
