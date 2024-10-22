from typing import Optional, Literal, TYPE_CHECKING
from pydantic import BaseModel, Field, ConfigDict
from datetime import datetime
import logging
import uuid

if TYPE_CHECKING:
    from .database import PostgresDB

STATUS = Literal["RUNNING", "COMPLETED", "FAILED", "UNKNOWN", "PARTIAL"]

class Color:
    BLUE = "\033[34m"
    CYAN = "\033[36m"
    YELLOW = "\033[33m"
    GREEN = "\033[32m"
    RED = "\033[31m"
    MAGENTA = "\033[35m"
    LIGHT_YELLOW = "\033[93m"
    LIGHT_GREEN = "\033[92m"
    GRAY = "\033[90m"
    R = "\033[0m"

STATUS_COLOR = {
    "RUNNING": f"{Color.YELLOW}RUNNING{Color.R}",
    "COMPLETED": f"{Color.GREEN}COMPLETED{Color.R}",
    "FAILED": f"{Color.RED}FAILED{Color.R}",
    "UNKNOWN": f"{Color.MAGENTA}UNKNOWN{Color.R}",
    "PARTIAL": f"{Color.MAGENTA}PARTIAL{Color.R}"
}

TYPE_COLOR = {
    # "MAIN": f"{Color.CYAN}MAIN{Color.R}",
    # "TASK": f"{Color.BLUE}TASK{Color.R}",
    # "HTTP": "HTTP",
    # "DB": f"{Color.YELLOW} DB {Color.R}"
    "MAIN": "MAIN",
    "TASK": "TASK",
    "HTTP": "HTTP",
    "DB": " DB "
}

METHOD_COLOR = {
    "GET": "GET",
    "POST": f"{Color.CYAN}POST{Color.R}",
    "PATCH": f"{Color.YELLOW}PATCH{Color.R}",
    "PUT": f"{Color.BLUE}PUT{Color.R}",
    "DELETE": f"{Color.RED}DELETE{Color.R}",
    "OPTIONS": "OPTIONS"
}

LOGGER = logging.getLogger()

class PiperBase(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))

class PiperLog(PiperBase):
    __tablename__: str = "test"
    log_type: str
    pipeline: str
    start_time: datetime = Field(default_factory=datetime.now)
    end_time: datetime = None
    duration: float = None
    status: STATUS = "RUNNING"
    error_message: Optional[str] = None
    finished: bool = Field(default=False, exclude=True)
    write_db: bool = Field(default=True, exclude=True)
    log_init: bool = Field(default=True, exclude=True)
    
    def model_post_init(self, __context):
        if self.log_init:
            self.log()
        return super().model_post_init(__context)

    def finish(self, status: STATUS, error_message = None):
        if not self.finished:
            self.end_time = datetime.now()
            self.duration = (self.end_time - self.start_time).total_seconds()
            self.status = status
            self.error_message = str(error_message) if error_message else None
            self.finished = True
            self.log()
            
    def sql_upsert(self) -> tuple[str, list]:
        serialized_data = self.model_dump(exclude_none=True)
        columns = ", ".join([f'"{field}"' for field in serialized_data.keys()])
        placeholders = ", ".join([f"${i+1}" for i in range(len(serialized_data))])
        update_set_clause = ", ".join([f'"{field}" = EXCLUDED."{field}"' for field in serialized_data.keys() if field != 'id'])
        sql = f"""
        INSERT INTO {self.__tablename__} ({columns})
        VALUES ({placeholders})
        ON CONFLICT ("id") DO UPDATE
        SET {update_set_clause};
        """
        return sql, list(serialized_data.values())

    def sql_insert(self) -> tuple[str, list]:
        serialized_data = self.model_dump(exclude_none=True)
        columns = ", ".join([f'"{field}"' for field in serialized_data.keys()])
        placeholders = ", ".join([f"${i+1}" for i in range(len(serialized_data))])
        sql = f"""
        INSERT INTO {self.__tablename__} ({columns})
        VALUES ({placeholders});
        """
        return sql, list(serialized_data.values())

    @classmethod
    def create_table_sql(cls) -> str:
        columns = []
        for field_name, field in cls.model_fields.items():
            if field.exclude:
                continue  
            column_type = "TEXT"
            if field.annotation == int:
                column_type = "INTEGER"
            elif field.annotation == float:
                column_type = "REAL"
            elif field.annotation == datetime:
                column_type = "TIMESTAMP"
            columns.append(f'"{field_name}" {column_type}{" PRIMARY KEY" if field_name == "id" else ""}')
        return f'CREATE TABLE IF NOT EXISTS {cls.__tablename__} ({", ".join(columns)});'

    def log(self):
        data = self.model_dump(exclude_none=True)
        items = [
            f"{data['pipeline']:<10}",
            TYPE_COLOR.get(data['log_type']),
            STATUS_COLOR.get(data['status']),
            f"{Color.BLUE}{data.get('task')}{Color.R}" if 'task' in data else None,
            data.get('transaction'),
            data.get('table'),
            f"{data['rows']} rows" if 'rows' in data else None,
            METHOD_COLOR.get(data.get('method')),
            str(data['status_code']) if 'status_code' in data else None,
            f"{Color.GREEN}{data['duration']:.2f}s{Color.R}" if 'duration' in data else None,
            f"{Color.GRAY}{data['url']}{Color.R}" if 'url' in data else None,
            f"{data['errors']} errors" if data.get('errors') else None,
            data.get('error_message') or data.get('message')
        ]
        log_method = getattr(LOGGER, 'error' if data['status'] == 'FAILED' else 'info')
        log_method(" | ".join(filter(None, items)))


# class TransactionLog(PiperLog):
#     __tablename__ = "logs.db_ops"
#     run_id: str
#     log_type: str = "DB"
#     table: str
#     rows: int = 0
#     transaction: TRANSACTION = "UPSERT"
#     message: str = None