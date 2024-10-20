from typing import Callable, Coroutine, Optional, TYPE_CHECKING
from datetime import datetime
from datetime import datetime
import asyncio

from .run import Run
from ..models import TaskRun

if TYPE_CHECKING:
    from ..database import PostgresDB
    from .pipeline import Pipeline

class Task:
    def __init__(
        self,
        pipeline: "Pipeline",
        func: Callable[["Run"], Coroutine],
        name: Optional[str] = None,
        run_first: bool = False,
        run_last: bool = False,
        interval_minutes: Optional[int] = None,
        main: bool = False,
        db: "PostgresDB" = None
    ):
        self.func = func
        self.pipeline = pipeline
        self.db = db
        self.name = name or func.__name__
        self.run_first = run_first
        self.run_last = run_last
        self.interval_minutes = interval_minutes
        self.main = main
        self.last_run: Optional[datetime] = None  # Track last run time for interval tasks

    async def __call__(self, run: "Run" = None, *args, **kwargs):
        task_run = TaskRun(run_id=run.id, pipeline=run.pipeline.name, task=self.name)
        await run.logger.log_task(task_run)
        try:
            await self.func(run, *args, **kwargs)
            task_run.finish("Completed")
            self.last_run = task_run.end_time  # Update last run time
            
        except Exception as e:
            task_run.finish("Failed", e)
            if run.config.raise_errors:
                raise e 
        
        finally:
            if task_run.status == "Running":
                task_run.finish("Failed")
            await run.logger.log_task(task_run)

    async def run_at_interval(self, run: Run):
        while True:
            if self.interval_minutes:
                await asyncio.sleep(self.interval_minutes * 60)
                await self(run)
                
                
