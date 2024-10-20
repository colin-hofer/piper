from pydantic import Field
from typing import TYPE_CHECKING, Optional

from ..models import PiperLog, Config
from ..database import PostgresDB
from ..logger import Logger
from ..http import HTTPClient

if TYPE_CHECKING:
    from .pipeline import Pipeline

class Run(PiperLog):
    token: str = None
    headers: dict = None
    cookies: dict = None
    errors: int = 0
    config: Config = Field(default_factory=Config)
    pipeline: "Pipeline" = Field(exclude=True)
    db: Optional["PostgresDB"] = Field(exclude=True, default_factory=PostgresDB)
    logger: Optional["Logger"] = Field(default=None, exclude=True)
    http: Optional["HTTPClient"] = Field(default=None, exclude=True)
    
    def model_post_init(self, __context):
        if self.logger is None:
            self.logger = Logger(self.db)
        if self.http is None:
            self.http = HTTPClient(self)
        return super().model_post_init(__context)
        
    
