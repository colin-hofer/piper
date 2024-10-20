from typing import List, Callable, Coroutine, TYPE_CHECKING
import asyncio
from .run import Run
from .task import Task
from ..logger import Logger
from ..models import Config

if TYPE_CHECKING:
    from ..database import BaseDB

class Pipeline:
    db: "BaseDB" = None

    def __init__(self, name: str, db: "BaseDB" = None, logger: Logger = None):
        self.name = name
        self.db = db
        self.logger = logger or Logger(self.db)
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
            self.logger.pipeline_locked(self)
            return
        self._is_locked = config.lock_pipeline
        await self.logger.init_logs()
        run = Run(
            pipeline=self, 
            config=config, 
            db=self.db,
            logger=self.logger
        )
        await self.logger.log_run(run)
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

                run.finish("Completed")
            except Exception as e:
                run.finish("Failed", error=e)
                run.errors += 1
                raise e
            finally:
                # Ensure interval tasks are cancelled
                if interval_task_group and not interval_task_group.cancelled():
                    interval_task_group.cancel()
                    try:
                        await interval_task_group  # Await cancellation of interval tasks
                    except asyncio.CancelledError:
                        pass
                if run.status == "Running":
                    run.finish("Failed")
                await self.logger.log_run(run)
                self._is_locked = False
                

# Rebuild Run model after Pipeline is defined
Run.model_rebuild()