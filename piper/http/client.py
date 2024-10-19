import aiohttp
import asyncio
import time
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.pipeline import Pipeline

class HTTPClient:
    def __init__(self, pipeline: "Pipeline"):
        self.pipeline = pipeline
        self.config = pipeline.config
        self.semaphore = asyncio.Semaphore(pipeline.config.concurrency)
        self._auth_lock = asyncio.Lock()
        self._bypass_auth = False
        self._session = None

    @asynccontextmanager
    async def get_session(self):
        if self._session is None:
            async with aiohttp.ClientSession() as session:
                self._session = session
                try:
                    yield self._session
                finally:
                    self._session = None
        else:
            yield self._session

    async def request(
        self, method: str, url: str, response_type: str = "json", **kwargs
    ):
        """Enforce concurrency limits on HTTP requests and ensure authorization."""
        async with self.semaphore:
            timeout = aiohttp.ClientTimeout(total=self.config.timeout)
            start_time = datetime.now()
            message = None
            try:
                await self.pipeline.check_auth()
                async with self.get_session() as session:
                    async with session.request(
                        method, url, timeout=timeout, **kwargs
                    ) as response:
                        duration = (datetime.now() - start_time).total_seconds()
                        status_code = response.status
                        response.raise_for_status()
                        return await self._handle_response(response, response_type)
                print(response)
            except Exception as e:
                duration = (datetime.now() - start_time).total_seconds()
                message = str(e)
                status_code = None
            finally:
                await self.log(
                    start_time,
                    self.pipeline.name,
                    self.pipeline.config.id,
                    self.pipeline.run_id,
                    method,
                    None,
                    status_code,
                    url,
                    message,
                    duration,
                )

    async def log(
        self,
        timestamp: float,
        pipeline: str,
        config_id: str,
        run_id: str,
        method: str,
        task: str,
        status_code: int,
        url: str,
        message: str,
        duration: float,
    ):
        sql = """
            INSERT INTO logs.http (timestamp, pipeline, config_id, run_id, method, task, status_code, url, message, duration)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """
        await self.pipeline.db.execute(
            sql,
            [
                timestamp,
                pipeline,
                config_id,
                run_id,
                method,
                task,
                status_code,
                url,
                message,
                duration,
            ],
        )

    async def _handle_response(self, response: aiohttp.ClientResponse, response_type: str):
        if response_type == 'json':
            return await response.json()
        elif response_type == 'text':
            return await response.text()
        elif response_type == 'bytes':
            return await response.read()
        else:
            raise ValueError(f"Unsupported response type: {response_type}")

    async def get(self, url, **kwargs):
        return await self.request('GET', url, **kwargs)

    async def post(self, url, **kwargs):
        return await self.request('POST', url, **kwargs)

    async def put(self, url, **kwargs):
        return await self.request('PUT', url, **kwargs)

    async def patch(self, url, **kwargs):
        return await self.request('PATCH', url, **kwargs)

    async def get_offset_paginated(self, url, page_size=1000, data_path="records", **kwargs):
        all_data = []
        offset = 0
        params = kwargs.get('params', {}).copy()
        params['limit'] = page_size
        while True:
            params["offset"] = offset
            response_data = await self.get(url, params=params, **kwargs)
            data = response_data[data_path]
            all_data.extend(data)
            if len(data) < page_size:
                break
            offset += page_size
        return all_data
