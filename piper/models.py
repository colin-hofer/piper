from typing import Optional, Literal, List, TYPE_CHECKING
from pydantic import BaseModel, Field, ConfigDict
from datetime import datetime
import uuid

STATUS = Literal["Running", "Completed", "Failed"]
METHOD = Literal["GET", "PUT", "POST", "PATCH", "DELETE"]

if TYPE_CHECKING:
    from .core.pipeline import Pipeline
    from .logger import Logger
    from .http import HTTPClient
    from .database import PostgresDB

def generate_uuid() -> str:
    """Generates a new UUID string."""
    return str(uuid.uuid4())

def current_time() -> datetime:
    """Returns the current time."""
    return datetime.now()


class PiperBase(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    id: str = Field(default_factory=generate_uuid)
    

class PiperLog(PiperBase):
    start_time: datetime = Field(default_factory=current_time)
    end_time: datetime = None
    duration: float = 0
    status: STATUS = "Running"
    error: Optional[str] = None

    def finish(self, status: str, error: str = None):
        if error:
            self.error = str(error)
        self.status = status
        self.end_time = current_time()
        self.duration = (self.end_time - self.start_time).total_seconds()

        
class Config(PiperBase):
    created_at: datetime = Field(default_factory=current_time)
    concurrency: int = 5
    rate_limit_per_second: int = 10
    raise_errors: bool = False
    lock_pipeline: bool = False
    tasks: List[str] = None
    
    base_url: str = None
    api_key: str = None
    username: str = None

class TaskRun(PiperLog):
    run_id: str
    task: str
    pipeline: str
    
        
class RequestLog(PiperLog):
    run_id: str
    task: str = None
    pipeline: str
    method: METHOD
    url: str
    status_code: int = 999
    
    def finish(self, status_code: int = 999, error: str = None):
        status = "Failed" if status_code >= 300 else "Completed"
        self.status_code = status_code
        return super().finish(status, error)