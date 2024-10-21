from typing import Callable, Coroutine, Optional, TYPE_CHECKING
from datetime import datetime
from datetime import datetime
import asyncio
from .run import Run
from ..models import PiperLog

if TYPE_CHECKING:
    from ..database import PostgresDB
    from .pipeline import Pipeline


class TaskRun(PiperLog):
    __tablename__ = "logs.task_run"
    log_type: str = "TASK"
    run_id: str
    
    def model_post_init(self, __context):
        self.log()
        return super().model_post_init(__context)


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
    ):
        self.func = func
        self.pipeline = pipeline
        self.name = name or func.__name__
        self.run_first = run_first
        self.run_last = run_last
        self.interval_minutes = interval_minutes
        self.main = main
        self.last_run: Optional[datetime] = None  # Track last run time for interval tasks

    async def __call__(self, run: "Run" = None, *args, **kwargs):
        task_run = TaskRun(run_id=run.id, pipeline=run.pipeline, task=self.name)
        await run.db.execute(*task_run.sql_upsert())
        
        try:
            result = await self.func(run, *args, **kwargs)
            task_run.finish("COMPLETED")
            self.last_run = task_run.end_time  # Update last run time
            return result
        
        except Exception as e:
            task_run.finish("FAILED", e)
            if run.config.raise_errors:
                raise e 
        
        finally:
            if not task_run.finished:
                task_run.finish("FAILED")
            await run.db.execute(*task_run.sql_upsert())

    async def run_at_interval(self, run: Run):
        while True:
            if self.interval_minutes:
                await asyncio.sleep(self.interval_minutes * 60)
                await self(run)
                
                
