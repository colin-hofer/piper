from typing import Callable, Coroutine, Optional, Union, Any, TYPE_CHECKING
from datetime import datetime
from datetime import datetime
import inspect
import asyncio
from .run import Run
from ..models import PiperLog

if TYPE_CHECKING:
    from ..database import PostgresDB
    from .pipeline import Pipeline


class TaskRun(PiperLog):
    __tablename__ = "logs.task_run"
    task: Optional[str] = None
    log_type: str = "TASK"
    run_id: str


class Task:
    def __init__(
        self,
        pipeline: "Pipeline",
        func: Callable[..., Coroutine],
        name: Optional[str] = None,
        run_first: bool = False,
        run_last: bool = False,
        depends_on: Optional[Union[str, list, Callable]] = None,
        interval_minutes: Optional[int] = None,
        main: bool = False,
    ):
        self.func = func
        self.pipeline = pipeline
        self.name = name or func.__name__
        self.fname = func.__name__
        self.run_first = run_first
        self.run_last = run_last
        self.depends_on = depends_on if isinstance(depends_on, list) else [depends_on]
        self.interval_minutes = interval_minutes
        self.main = main
        self.last_run: Optional[datetime] = None  
        sig = inspect.signature(self.func)
        self.expects_run = 'run' in sig.parameters
        self.is_async = asyncio.iscoroutinefunction(self.func)  # Check if the function is async

    def __eq__(self, other):
        if isinstance(other, str):
            return other == self.name or other == self.fname
        elif callable(other):
            return other.__name__ == self.name and other.__name__ == self.fname
        elif isinstance(other, TaskRun):
            return other.task == self.name
        return False
    
    async def __call__(self, *args, **kwargs):
        run, args, kwargs = self._parse_args(*args, **kwargs)
        task_run = TaskRun(run_id=run.id, pipeline=run.pipeline, task=self.name, write_db=run.config.log_db)
        await run.upsert_log(task_run)
        try:
            if self.is_async:
                result = await self.func(*args, **kwargs)
            else:
                result = self.func(*args, **kwargs)
            task_run.finish("COMPLETED")
            self.last_run = task_run.end_time
            return result
        except Exception as e:
            task_run.finish("FAILED", e)
            run.errors += 1
            if run.config.raise_errors:
                raise e
        finally:
            if not task_run.finished:
                task_run.finish("FAILED")
            run.task_runs.append(task_run)
            await run.upsert_log(task_run) 

    def _parse_args(self, *args: Any, **kwargs: Any) -> tuple[Optional[Run], tuple, dict]:
        run = kwargs.pop('run', None) if kwargs else (args[0] if args and isinstance(args[0], Run) else None)
        if run:
            args = args[1:] if args and isinstance(args[0], Run) else args
        else:
            run = self.pipeline.default_run
        if self.expects_run:
            args = (run, *args)
        return run, args, kwargs
    
    async def run_at_interval(self, run: Run):
        while True:
            if self.interval_minutes:
                await asyncio.sleep(self.interval_minutes * 60)
                await self(run)