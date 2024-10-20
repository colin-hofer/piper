import aiosqlite
from contextlib import asynccontextmanager
from typing import List, Optional, Tuple, Dict, Union, Any
import polars as pl
import logging
import hashlib
from datetime import datetime
import asyncio
import os
import sqlite3

class SQLiteDB:
    def __init__(self, db_directory: str = "db"):
        self.db_directory = db_directory
        self.main_db_path = os.path.join(db_directory, "main.db")
        self.conn: Optional[aiosqlite.Connection] = None
        self.logger = logging.getLogger("SQLiteDB")
        self.attached_dbs = set()

        # Ensure the database directory exists
        os.makedirs(db_directory, exist_ok=True)

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def connect(self):
        self.logger.info("Attempting to connect to the main database")
        if not self.conn:
            try:
                self.conn = await aiosqlite.connect(self.main_db_path)
                self.conn.row_factory = aiosqlite.Row
                self.logger.info("Successfully connected to the main database")
            except Exception as e:
                self.logger.error(f"Failed to connect to the main database: {str(e)}")
                raise

    async def close(self):
        if self.conn:
            await self.conn.close()
            self.conn = None

    @asynccontextmanager
    async def get_connection(self):
        if not self.conn:
            await self.connect()
        yield self.conn

    async def execute(self, sql: str, params: Any = None) -> str:
        async with self.get_connection() as conn:
            cursor = await conn.execute(sql, params or [])
            await conn.commit()
            return cursor.rowcount

    async def query(self, 
                    sql: str, 
                    params: Optional[Union[List, Dict]] = None, 
                    as_polars: bool = False
                   ) -> Union[List[Dict[str, Any]], pl.DataFrame]:
        async with self.get_connection() as conn:
            cursor = await conn.execute(sql, params or [])
            results = await cursor.fetchall()
            
        data = [dict(row) for row in results]
        
        return pl.DataFrame(data) if as_polars else data

    @staticmethod
    def get_sql_type(pl_dtype):
        type_mapping = {
            pl.Int8: "INTEGER",
            pl.Int16: "INTEGER",
            pl.Int32: "INTEGER",
            pl.Int64: "INTEGER",
            pl.UInt8: "INTEGER",
            pl.UInt16: "INTEGER",
            pl.UInt32: "INTEGER",
            pl.UInt64: "INTEGER",
            pl.Float32: "REAL",
            pl.Float64: "REAL",
            pl.Decimal: "REAL",
            pl.Boolean: "INTEGER",
            pl.Utf8: "TEXT",
            pl.String: "TEXT",
            pl.Binary: "BLOB",
            pl.Date: "TEXT",
            pl.Datetime: "TEXT",
            pl.Time: "TEXT",
            pl.Duration: "INTEGER",
            pl.Categorical: "TEXT",
            pl.Enum: "INTEGER",
            pl.List: "TEXT",
            pl.Struct: "TEXT",
            pl.Null: "TEXT",
            pl.Object: "TEXT"
        }
        return type_mapping.get(pl_dtype, "TEXT")
    
    @staticmethod
    def parse_table_name(full_table_name: str) -> Tuple[Optional[str], str]:
        parts = full_table_name.split('.')
        return (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])

    @classmethod
    def generate_temp_table_name(cls, table_name) -> str:
        schema, table = cls.parse_table_name(table_name)
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        hash_suffix = hashlib.md5(f"{table}{timestamp}".encode()).hexdigest()[:8]
        return f"{'temp_' if not schema else ''}{table}_{hash_suffix}"

    async def table_exists(self, schema: str, table_name: str) -> bool:
        sql = """
        SELECT name FROM sqlite_master
        WHERE type='table' AND name=?
        """
        result = await self.query(sql, [table_name])
        return len(result) > 0

    async def create_table(self, table_name: str, df: pl.DataFrame, primary_keys: Optional[List[str]] = None) -> None:
        columns = []
        for col_name, dtype in df.schema.items():
            sql_type = self.get_sql_type(dtype)
            is_pk = primary_keys and col_name in primary_keys
            nullable = "NOT NULL" if is_pk else ""
            columns.append(f'"{col_name}" {sql_type} {nullable}')
        if primary_keys:
            pk_columns = ', '.join(f'"{pk}"' for pk in primary_keys)
            columns.append(f"PRIMARY KEY ({pk_columns})")
        columns_sql = ',\n    '.join(columns)
        create_table_sql = f"""
        CREATE TABLE {table_name} (
            {columns_sql}
        )
        """
        await self.execute(create_table_sql)

    async def insert(self, df: pl.DataFrame, table: str):
        async with self.get_connection() as conn:
            columns = df.columns
            values = [tuple(row) for row in df.rows()]
            column_names = ','.join(f'"{col}"' for col in columns)
            placeholders = ','.join(['?' for _ in columns])
            insert_query = f"INSERT INTO {table} ({column_names}) VALUES ({placeholders})"
            await conn.executemany(insert_query, values)
            await conn.commit()

    async def drop_table(self, table: str):
        await self.execute(f"DROP TABLE IF EXISTS {table}")

    async def upsert(self, destination: str, source: str, columns: list, primary_keys: list):
        pk_conditions = " AND ".join([f"excluded.{pk} = {destination}.{pk}" for pk in primary_keys])
        non_pk_columns = [col for col in columns if col not in primary_keys]
        update_stmt = ", ".join(f"{col} = excluded.{col}" for col in non_pk_columns)
        upsert_query = f"""
            INSERT INTO {destination}
            SELECT * FROM {source}
            ON CONFLICT ({', '.join(primary_keys)})
            DO UPDATE SET {update_stmt}
            WHERE {pk_conditions}
        """
        await self.execute(upsert_query)

    async def create_schema(self, schema: str):
        print(f"Starting create_schema for '{schema}'")
        schema_db_path = os.path.join(self.db_directory, f"{schema}.db")
        
        if schema not in self.attached_dbs:
            print(f"Schema '{schema}' not in attached_dbs")
            
            # Create the database file if it doesn't exist
            if not os.path.exists(schema_db_path):
                print(f"Creating new database file for schema '{schema}': {schema_db_path}")
                try:
                    conn = sqlite3.connect(schema_db_path)
                    conn.close()
                    print(f"Successfully created database file for schema '{schema}'")
                except Exception as e:
                    self.logger.error(f"Failed to create database file for schema '{schema}': {str(e)}")
                    raise
            
            try:
                print("Checking connection status")
                if self.conn is None:
                    print("No active connection, attempting to connect")
                    await self.connect()
                
                print(f"Attempting to attach database for schema '{schema}'")
                attach_sql = f"ATTACH DATABASE '{schema_db_path}' AS {schema}"
                print(f"Executing SQL: {attach_sql}")
                
                await asyncio.wait_for(self.conn.execute(attach_sql), timeout=5.0)
                print(f"Successfully executed ATTACH DATABASE for schema '{schema}'")
                
                self.attached_dbs.add(schema)
                print(f"Successfully attached database for schema '{schema}'")
            except asyncio.TimeoutError:
                self.logger.error(f"Timeout while attaching database for schema '{schema}'")
                raise
            except Exception as e:
                self.logger.error(f"Error attaching database for schema '{schema}': {str(e)}")
                raise
        else:
            print(f"Schema '{schema}' already attached")
        
        print(f"Finished create_schema for '{schema}'")

    async def write(self, df: pl.DataFrame, table_name: str, if_exists: str = 'upsert',
                    chunk_size: int = 10000, primary_keys: Optional[List[str]] = None) -> None:
        
        df = df.drop_nulls(primary_keys).unique(primary_keys) if primary_keys else df
        
        if len(df) == 0:
            self.logger.warning("Empty DataFrame provided, no data written")
            return

        valid_modes = ('replace', 'append', 'fail', 'upsert')
        if if_exists not in valid_modes:
            raise ValueError(f"if_exists must be one of {valid_modes}")

        if if_exists == 'upsert' and not primary_keys:
            raise ValueError("primary_keys required for upsert mode")

        if primary_keys and not all(pk in df.columns for pk in primary_keys):
            missing_keys = set(primary_keys) - set(df.columns)
            raise ValueError(f"Primary keys not found in DataFrame: {missing_keys}")

        schema, base_table_name = self.parse_table_name(table_name)
        full_table_name = f"{schema+'.' if schema else ''}{base_table_name}"

        try:
            if schema:
                await self.create_schema(schema)
            if await self.table_exists(schema, base_table_name):
                if if_exists == 'fail':
                    raise ValueError(f"Table {full_table_name} already exists")
                elif if_exists == 'replace':
                    await self.drop_table(full_table_name)
                    await self.create_table(full_table_name, df, primary_keys)
                elif if_exists == 'upsert':
                    temp_table = self.generate_temp_table_name(full_table_name)
                    await self.create_table(temp_table, df)
                    for i in range(0, df.height, chunk_size):
                        chunk = df.slice(i, chunk_size)
                        await self.insert(chunk, temp_table)
                    await self.upsert(full_table_name, temp_table, df.columns, primary_keys)
                    await self.drop_table(temp_table)
            else:
                await self.create_table(full_table_name, df, primary_keys)
                for i in range(0, df.height, chunk_size):
                    chunk = df.slice(i, chunk_size)
                    await self.insert(chunk, full_table_name)

            self.logger.info(f"Successfully wrote {len(df)} rows to {full_table_name}")

        except Exception as e:
            self.logger.error(f"Error writing to database: {str(e)}")
            raise