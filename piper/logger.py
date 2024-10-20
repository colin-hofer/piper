from typing import TYPE_CHECKING
from loguru import logger
from .database import PostgresDB

if TYPE_CHECKING:
    from .core import Run, Pipeline
    from .models import RequestLog, TaskRun

BLUE = "\033[34m"
CYAN = "\033[36m"
YELLOW = "\033[33m"
GREEN = "\033[32m"
RED = "\033[31m"
MAGENTA = "\033[35m"
LIGHT_BLUE = "\033[94m"
LIGHT_CYAN = "\033[96m"
LIGHT_YELLOW = "\033[93m"
LIGHT_GREEN = "\033[92m"
LIGHT_RED = "\033[91m"
LIGHT_MAGENTA = "\033[95m"
WHITE = "\033[97m"
GRAY = "\033[90m"
BLACK = "\033[30m"
R = "\033[0m"


class Logger:

    def __init__(self, db: "PostgresDB"):
        # Simple format with timestamp, log level, and message
        self.db = db
        custom_format = "<blue>{time:YYYY-MM-DD HH:mm:ss}</blue> | <level>{level}</level> | {message}"
        logger.remove()  
        logger.add(lambda msg: print(msg, end=""), format=custom_format, colorize=True)
        self.info = logger.info
        self.error = logger.error
        self.warning = logger.warning
        self.critical = logger.critical

    def _log_run(self, run: "Run"):
        """Log information about a pipeline run."""
        error_text = f" | {RED}{run.errors} errors{R}" if run.errors else ""
        details = f" | {LIGHT_YELLOW}{run.duration:.2f}s{R}" if run.status != "Running" else ""
        msg = f"{MAGENTA}MAIN{R} | {run.pipeline.name} | Status: {LIGHT_GREEN if run.status == 'Completed' else LIGHT_YELLOW}{run.status}{R}{details}{error_text}"
        log_level = "ERROR" if run.status == "Failed" or run.errors > 0 else "INFO"
        logger.opt(ansi=True).log(log_level, msg)

    def _log_task(self, task_run: "TaskRun"):
        """Log information about a task run."""
        details = f" | {LIGHT_YELLOW}{task_run.duration:.2f}s{R}" if task_run.status != "Running" else ""
        error_text = f" | {RED}Error: {task_run.error}{R}" if task_run.error else ""
        msg = f"{LIGHT_CYAN}TASK{R} | {task_run.pipeline} | Task: {task_run.task} | Status: {LIGHT_GREEN if task_run.status == 'Completed' else LIGHT_YELLOW}{task_run.status}{R}{details}{error_text}"
        log_level = "ERROR" if task_run.status == "Failed" else "INFO"
        logger.opt(ansi=True).log(log_level, msg)

    def _log_http(self, log: "RequestLog"):
        """Log information about an HTTP request."""
        error_text = f" | {RED}Error: {log.error}{R}" if log.error else ""
        msg = f"HTTP | {log.pipeline} | {log.method} | {LIGHT_GREEN if log.status_code==200 else LIGHT_YELLOW}{log.status_code}{R} | {LIGHT_YELLOW}{log.duration:.2f}s{R} | {GRAY}{log.url}{R}{error_text}"
        log_level = "ERROR" if log.status == "Failed" else "INFO"
        logger.opt(ansi=True).log(log_level, msg)
        
    def pipeline_locked(self, pipeline: "Pipeline"):
        msg = f"{MAGENTA}MAIN{R} | {pipeline.name} | Pipeline is locked and currently running"
        logger.opt(ansi=True).log("WARNING", msg)
        
    async def log_run(self, run: "Run"):
        """Insert a new pipeline run log, or update it if it already exists."""
        self._log_run(run)
        query = """
        INSERT INTO logs.pipeline_run (id, pipeline, start_time, end_time, duration, status, errors)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (id)
        DO UPDATE SET
            pipeline = EXCLUDED.pipeline,
            start_time = EXCLUDED.start_time,
            end_time = EXCLUDED.end_time,
            duration = EXCLUDED.duration,
            status = EXCLUDED.status,
            errors = EXCLUDED.errors
        """
        await self.db.execute(query, [
            run.id, 
            run.pipeline.name, 
            run.start_time, 
            run.end_time,
            run.duration,
            run.status, 
            run.errors
        ])

    async def log_task(self, task_run: "TaskRun"):
        """Insert a new task run log, or update it if it already exists."""
        self._log_task(task_run)
        query = """
        INSERT INTO logs.task_run (id, pipeline, run_id, task, start_time, end_time, duration, status, error)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (id) 
        DO UPDATE SET
            pipeline = EXCLUDED.pipeline,
            run_id = EXCLUDED.run_id,
            task = EXCLUDED.task,
            start_time = EXCLUDED.start_time,
            end_time = EXCLUDED.end_time,
            duration = EXCLUDED.duration,
            status = EXCLUDED.status,
            error = EXCLUDED.error
        """
        await self.db.execute(query, [
            task_run.id, 
            task_run.pipeline,
            task_run.run_id, 
            task_run.task, 
            task_run.start_time, 
            task_run.end_time,
            task_run.duration,
            task_run.status,
            task_run.error
        ])
        
    async def log_http(self, log: "RequestLog"):
        """Insert a new HTTP request log."""
        self._log_http(log)
        query = """
        INSERT INTO logs.http_request (id, run_id, pipeline, task, start_time, end_time, duration, method, url, status_code, status, error)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        """
        await self.db.execute(query, [
            log.id,
            log.run_id,
            log.pipeline,
            log.task,
            log.start_time,
            log.end_time, 
            log.duration,
            log.method,
            log.url, 
            log.status_code, 
            log.status,
            log.error
        ])

    
