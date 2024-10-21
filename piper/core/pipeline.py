from typing import List, Callable, Coroutine, TYPE_CHECKING
import asyncio
from .task import Task, TaskRun
from .run import Config, Run
from ..http import RequestLog
from ..database import PostgresDB, TransactionLog
from ..logger import LOGGER

if TYPE_CHECKING:
    from ..database import PostgresDB

class Pipeline:

    def __init__(self, name: str):
        self.name = name
        self.tasks: List[Task] = []
        self._is_locked = False

    def task(self, **kwargs):
        """Decorator to create a pipeline task with flexible behavior."""
        def decorator(func: Callable[[Run], Coroutine]):
            obj = Task(self, func, **kwargs)
            self.tasks.append(obj)
            return obj
        return decorator
        
    async def _run_main(self, config: "Config", run: Run):
        selected_tasks = [t for t in self.tasks if t.name in config.tasks] if config.tasks else self.tasks
        mains = [task for task in selected_tasks if task.main]
        await asyncio.gather(*[task(run) for task in mains])

    async def run(self, config: "Config"):
        
        if self._is_locked:
            print("PIPELINE IS LOCKED")
            return
        self._is_locked = config.lock_pipeline
        run = Run(
            pipeline=self.name,
            _pipeline=self, 
            config=config
        )
        await run.db.create_model_tables(Run, TaskRun, RequestLog, TransactionLog)
        await run.db.execute(*run.sql_upsert())
        interval_tasks = [task for task in self.tasks if task.interval_minutes]
        interval_task_group = asyncio.Future()  # Future that will track interval tasks
        async with run.http.get_session() as session:
            run.http._session = session
            try:

                await asyncio.gather(*[task(run) for task in self.tasks if task.run_first]) # First tasks
                interval_coroutines = [task.run_at_interval(run) for task in interval_tasks] 
                interval_task_group = asyncio.gather(*interval_coroutines) # Interval tasks 
                await self._run_main(config, run) # Main tasks
                await asyncio.gather(*[task(run) for task in self.tasks if task.run_last]) # Last tasks
                
                run.finish("COMPLETED")
                
            except Exception as e:
                run.finish("FAILED", error_message=e)
                run.errors += 1
                raise e
            finally:
                if interval_task_group and not interval_task_group.cancelled():
                    interval_task_group.cancel()
                    try:
                        await interval_task_group  # Await cancellation of interval tasks
                    except asyncio.CancelledError:
                        pass
                if run.status == "RUNNING":
                    run.finish("FAILED")
                await run.db.execute(*run.sql_upsert())
                self._is_locked = False
                

# Rebuild Run model after Pipeline is defined
Run.model_rebuild()