import asyncio
import polars as pl
from uuid import uuid4
from typing import List
from datetime import datetime
from contextlib import asynccontextmanager
from .config import Config
from .tasks import Task, Auth
from ..database.postgres import PostgresDB
from ..http.client import HTTPClient
from ..logger.tables import LOG_TABLES


class Pipeline:
    name: str
    auth_task: Auth = None
    tasks: List[Task] = []
    
    def __init__(self, config: Config):
        self.load_tasks()
        self.config = config
        self.db = PostgresDB(config.database_url)
        self.http = HTTPClient(self)
        self.running = False
        self.error_count = 0
        self._auth_lock = asyncio.Lock()
        self._bypass_auth = False
        
    async def get_last_run(self):
        
        await self.db.query(f"""
            SELECT MAX(timestamp) FROM logs.execution 
            WHERE pipeline='{self.name}' AND level='INFO'          
        """)

    async def run(self, *tasks):
        """Run all pipeline tasks or a subset if provided."""
        if self.running:
            raise RuntimeError(f"{self.name} pipeline already running")
        self.running = True
        self.error_count = 0
        try:
            await self.init_log_db()
            self.run_id = uuid4().hex
            self.running = True
            task_methods = [getattr(self, item) for item in tasks] if tasks else self.tasks
            async with self.http.get_session() as session:
                self.http._session = session
                try:
                    await self.check_auth()
                    await asyncio.gather(*(task() for task in task_methods))
                except Exception as e:
                    raise 
                finally:
                    await self.http._session.close()
        finally:
            self.running = False
            
    async def init_log_db(self):
        tasks = [self.db.execute(sql) for sql in LOG_TABLES]
        await asyncio.gather(*tasks)

    def load_tasks(self):
        for item in [getattr(self, item) for item in dir(self)]:
            if isinstance(item, Auth):
                self.auth_task = item
            elif isinstance(item, Task):
                self.tasks.append(item)
    
    @asynccontextmanager
    async def bypass_auth_context(self):
        """Context manager to allow bypassing auth lock."""
        self._bypass_auth = True
        try:
            yield
        finally:
            self._bypass_auth = False

    async def check_auth(self):
        """Check if authorization is required and refresh it if needed."""
        if self._bypass_auth or self.auth_task is None:
            return
        
        async with self._auth_lock:
            if self.auth_task.expires_at < datetime.now():
                async with self.bypass_auth_context():
                    await self.auth_task()

    async def upsert_df(self, df: pl.DataFrame, table_name: str, update_on: list):
        await self.db.write(df, f"{self.name}.{table_name}", primary_keys=update_on, if_exists='upsert')


