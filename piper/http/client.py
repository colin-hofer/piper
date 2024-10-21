import asyncio
import time
import aiohttp
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from typing import Callable, List, Optional, Any, Dict, Coroutine, Literal, TYPE_CHECKING
from io import BytesIO

from ..models import PiperLog

METHOD = Literal["GET", "PUT", "POST", "PATCH", "DELETE"]

if TYPE_CHECKING:
    from ..core.run import Run, Config
    from ..logger import Logger
    
class RequestLog(PiperLog):
    __tablename__ = "logs.http_request"
    run_id: str
    log_type: str = "HTTP"
    method: Optional[str] = None
    status_code: int = None
    url: Optional[str] = None
    
    def finish(self, status_code: int = None, error_message: str = None):
        self.status_code = status_code
        if status_code is None:
            status = "UNKNOWN"
        elif 200 <= status_code < 300:
            status = "COMPLETED"
        else:
            status = "FAILED"
        return super().finish(status, error_message)

class HTTPClient:
    config: "Config"
    logger: "Logger"
    
    def __init__(self, run: "Run"):
        self.run = run
        self.config = run.config
        
        self._semaphore = asyncio.Semaphore(self.config.concurrency)
        self._last_request_time: Optional[float] = None
        self._rate_limit_lock = asyncio.Lock()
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

    async def _rate_limit(self):
        """Ensure that requests respect the rate limit."""
        if self.config.rate_limit_per_second is not None:
            async with self._rate_limit_lock:
                if self._last_request_time is not None:
                    # Calculate the minimum time between requests (in seconds)
                    min_interval = 1 / self.config.rate_limit_per_second
                    elapsed = time.monotonic() - self._last_request_time

                    # If requests are happening too fast, wait for the remaining time
                    if elapsed < min_interval:
                        wait_time = min_interval - elapsed
                        await asyncio.sleep(wait_time)

                # Update the timestamp to the current time after waiting
                self._last_request_time = time.monotonic()

    async def request(self, method: str, url: str, response_type: str = "json", **kwargs) -> Dict[str, Any]:
        """Generic method to make an HTTP request."""
        async with self._semaphore:  # Enforce concurrency limits
            await self._rate_limit()  # Enforce rate limit
            http_log = RequestLog(run_id=self.run.id, pipeline=self.run.pipeline, method=method, url=url)
            response = None  # 
            try:
                async with self.get_session() as session:
                    response = await session.request(method, url, **kwargs)
                response.raise_for_status()
                http_log.finish(response.status)
                return await self._handle_response(response, response_type, **kwargs)
            except Exception as e:
                status_code = response.status if response is not None else 999
                http_log.finish(status_code, error_message=e)
                self.run.errors += 1
                if self.config.raise_errors:
                    raise e
            finally:
                if not http_log.finished:
                    http_log.finish()
                await self.run.db.execute(*http_log.sql_insert())

                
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
                
    async def _handle_response(self, response: aiohttp.ClientResponse, response_type: str, chunk_size: int = 1024, to_file: str = None, **kwargs):
        if response_type == 'json':
            return await response.json()
        elif response_type == 'text':
            return await response.text()
        elif response_type == 'file':
            with open(to_file, "wb") as f:
                async for chunk in response.content.iter_chunked(chunk_size):
                    f.write(chunk)
            return to_file
        else:
            raise ValueError(f"Unsupported response type: {response_type}")
    
    async def get(self, url: str, **kwargs) -> Dict[str, Any]:
        """Send a GET request."""
        return await self.request("GET", url, **kwargs)

    async def post(self, url: str, **kwargs) -> Dict[str, Any]:
        """Send a POST request."""
        return await self.request("POST", url, **kwargs)

    async def put(self, url: str, **kwargs) -> Dict[str, Any]:
        """Send a PUT request."""
        return await self.request("PUT", url, **kwargs)

    async def delete(self, url: str, **kwargs) -> Dict[str, Any]:
        """Send a DELETE request."""
        return await self.request("DELETE", url, **kwargs)

