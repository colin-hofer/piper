from typing import Callable, TYPE_CHECKING
from functools import wraps
from uuid import uuid4
import asyncio
import time
from datetime import datetime, timedelta
     
if TYPE_CHECKING:
    from .pipeline import Pipeline

class Task:
    def __init__(self, func: Callable, pipeline: "Pipeline", name=None):
        self.func = func
        self.pipeline = pipeline
        self.name = name or func.__name__
        self.is_coroutine = asyncio.iscoroutinefunction(func)

    async def __call__(self, *args, **kwargs):
        await self.log_start()
        status = "Failed"
        message = None
        try:
            if self.is_coroutine:
                result = await self.func(self.pipeline, *args, **kwargs)
            else:
                result = self.func(self.pipeline, *args, **kwargs)
            status = "Completed"
            return result
            
        except Exception as e:
            message = str(e)

        finally:
            await self.log_end(status, message)
            
        

    async def log_start(self):
        message = None
        self.start_time = datetime.now()
        self.id = uuid4().hex
        status = "Pending"
        sql = """
            INSERT INTO logs.task (id, run_id, start_time, end_time, pipeline, config_id, task, status, message, duration) 
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """
        params = [self.id, self.pipeline.run_id, self.start_time, None, self.pipeline.name, self.pipeline.config.id, self.name, status, message, 0.0]
        await self.pipeline.db.execute(sql, params)
        
    async def log_end(self, status: str, message: str = None):
        end_time = datetime.now()
        duration = (self.start_time - end_time).total_seconds()
        sql = """
            UPDATE logs.task SET end_time=$1, status=$2, message=$3, duration=$4 WHERE id=$5
        """
        params = [end_time, status, message, duration, self.id]
        await self.pipeline.db.execute(sql, params)
        
    async def last_run(self):
        data = await self.pipeline.db.query("""
            SELECT MAX(start_time) FROM logs.task 
            WHERE status='Completed' AND task=$1
            """, [self.name])
        return data[0]

class Auth(Task):
    def __init__(self, func: Callable, obj, name=None, expiration: int = None):
        super().__init__(func, obj, name)
        self.expiration = expiration
        self.expires_at = datetime.min

    async def __call__(self, *args, **kwargs):
        result = await super().__call__(*args, **kwargs)
        self.expires_at = datetime.now() + timedelta(minutes=self.expiration or 1440)
        return result

def task(name: str = None, auth: bool = False, auth_expiration: int = None) -> Task:
    def decorator(func):
        @wraps(func)
        def wrapper(self, *args, **kwargs):
            if auth or auth_expiration:
                return Auth(func, self, name=decorator.name, expiration=auth_expiration)
            return Task(func, self, name=decorator.name)
        
        if auth or auth_expiration:
            wrapper._is_auth = auth
        else:
            wrapper._is_task = True
        return property(wrapper)

    if callable(name):
        decorator.name = name.__name__
        return decorator(name)
    else:
        decorator.name = name
        return decorator

