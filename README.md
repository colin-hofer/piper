```
██████╗ ██╗██████╗ ███████╗██████╗ 
██╔══██╗██║██╔══██╗██╔════╝██╔══██╗
██████╔╝██║██████╔╝█████╗  ██████╔╝
██╔═══╝ ██║██╔═══╝ ██╔══╝  ██╔══██╗
██║     ██║██║     ███████╗██║  ██║
╚═╝     ╚═╝╚═╝     ╚══════╝╚═╝  ╚═╝
```

Piper is a lightweight data pipeline framework that leverages asynchronous functions, detailed logging, and provides useful tools for managing HTTP requests, token refreshes, and database operations from within pipelines. It is designed to streamline data workflows, making it ideal for data scientists, analysts, and engineers.

## Features

- **Asynchronous Pipelines**: Define and run tasks asynchronously to optimize performance.
- **Detailed Logging**: Comprehensive logging for monitoring and debugging.
- **HTTP Client**: Built-in HTTP client with rate limiting and logging.
- **Database Operations**: Built-in database client for Postgres with database operations with support for dataframes

<!-- ## Installation

To install Piper, use pip:

```bash
pip install piper
``` -->

## Quick Start

Here's a quick example to get you started with Piper:

```python
from piper import Pipeline, Run, Config

catfacts = Pipeline("Cat Facts")

@catfacts.task(main=True)
async def get_some_facts(run: Run):
    result = await run.http.get(f"{run.config.base_url}/fact")
    print(result['fact'])

config = Config(
    base_url="https://catfact.ninja"
)

if __name__ == "__main__":
    catfacts(config)
```
Here is the log output showing the pipeline execution. `MAIN` refers to the entire pipeline runtime, `TASK` refers to the specific decorated task, and `HTTP` refers to http requests made with the built-in `run.http` methods.
```bash
2024-10-21 19:18:55 | INFO | Cat Facts  | MAIN | RUNNING
2024-10-21 19:18:55 | INFO | Cat Facts  | TASK | RUNNING | get_some_facts
2024-10-21 19:18:55 | INFO | Cat Facts  | HTTP | COMPLETED | GET | 200 | 0.12s | https://catfact.ninja/fact
'Kittens who are taken along on short, trouble-free car trips to town tend to make good passengers when they get older. They get used to the sounds and motions of traveling and make less connection between the car and the visits to the vet.'
2024-10-21 19:18:55 | INFO | Cat Facts  | TASK | COMPLETED | get_some_facts | 0.12s
2024-10-21 19:18:55 | INFO | Cat Facts  | MAIN | COMPLETED | 0.12s
```


## Use Cases

### Data Pipeline Example

Piper can be used to create and manage complex data pipelines. Here's an example of how to set up a pipeline with tasks that run at different intervals and phases:

```python
from piper import Pipeline, Run, Config

DB = "postgres://user:password@localhost:5432/mydatabase"

my_pipeline = Pipeline("MyPipeline")

@my_pipeline.task(run_first=True, interval_minutes=15)
async def authenticate(run):
    data = {
        "grant_type": "password",
        "username": run.config.username,
        "password": run.config.api_key
    }
    url = f"{run.config.base_url}/Authenticate"
    response = await run.http.post(url, data=data)
    token = response['access_token']
    run.headers = {"Authorization": f"Bearer {token}"}

@my_pipeline.task(main=True)
async def fetch_data(run):
    data = await run.http.get_offset_paginated(f"{run.config.base_url}/DataEndpoint", headers=run.headers)
    df = DataFrame(data).collect()
    await run.db.write(df, 'mydatabase.data_table', primary_keys=['data_id'])

@my_pipeline.task(main=True)
async def fetch_processes(run):
    data = await run.http.get_offset_paginated(f"{run.config.base_url}/ProcessEndpoint", headers=run.headers)
    processed_data = ProcessedData(data, infer_schema_length=None).collect()
    await run.db.write(processed_data, 'mydatabase.processed_data', primary_keys=['process_id'])

if __name__ == "__main__":
    my_pipeline(db_url=DB, raise_all=True, http_per_second=100)
```
Or, to run the pipeline asynchronously (recommended when dealing with multiple pipeline runs)
```python
await my_pipeline.run(db_url=DB, raise_all=True, http_per_second=100)
```

## Advanced Configuration

Piper allows for advanced configuration through the `Config` class. A Config class is initialized using the keyword arguments passed to `Pipeline.__call__` or `Pipeline.run`. Alternatively a config object can be passed to the `config` keyword argument. `Config` allows configuration of various aspects of the pipeline, such as database URL, HTTP concurrency limits, and more. Config subclasses can be defined to pass additional arguments into the pipeline. When using a custom config subclass, pass it to the `config_model` attribute when initializing `Pipeline`.

```python
from piper.run import Config

config = Config(
    db_url="postgres://user:password@localhost:5432/mydatabase",
    http_concurrency_limit=50,
    http_per_second=20,
    raise_errors=True,
    lock_pipeline=True,
    tasks=["fetch_data", "fetch_processes"]
)
```
<!-- 
### Database Operations

Piper provides robust support for database operations, including upserts and transactions. Here's an example of how to use Piper to write data to a PostgreSQL database:

```python
import polars as pl
from piper.database import PostgresDB

async def write_to_db():
    db = PostgresDB(url="postgres://user:password@localhost:5432/mydatabase")
    await db.connect()
    
    df = pl.DataFrame({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"]
    })
    
    await db.write(df, "public.my_table", if_exists="UPSERT", primary_keys=["id"])
    await db.close()

# Run the function
import asyncio
asyncio.run(write_to_db())
```

### HTTP Client Usage

Piper includes an HTTP client with built-in rate limiting and logging. Here's an example of how to use it to make API requests:

```python
from piper.http import HTTPClient
from piper.run import Run, Config

async def fetch_data():
    config = Config(http_per_second=10)
    run = Run(config=config)
    http_client = HTTPClient(run)
    
    async with http_client.get_session() as session:
        response = await http_client.get("https://api.example.com/data")
        print(response)

# Run the function
import asyncio
asyncio.run(fetch_data())
```

## Logging and Monitoring

Piper provides extensive logging and monitoring capabilities to help you track the execution of your pipelines and tasks. Logs are stored in the database and can be queried for analysis:

```python
from piper.logger import LOGGER

LOGGER.info("Pipeline started")
LOGGER.error("An error occurred")
```

For more detailed examples and use cases, please refer to the [official documentation](https://piper-docs.example.com).

## Contributing

We welcome contributions! Please read our [contributing guide](CONTRIBUTING.md) to get started.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.

## Contact

For any questions or feedback, please open an issue on our [GitHub repository](https://github.com/yourusername/piper). -->
<!-- 
## Use Cases

### Data Pipeline Example

Piper can be used to create and manage complex data pipelines. Here's an example of how to set up a pipeline with tasks that run at different intervals and phases:

```python
from piper.pipeline import Pipeline
from piper.run import Config

DB = "postgres://user:password@localhost:5432/mydatabase"

my_pipeline = Pipeline("MyPipeline")

@my_pipeline.task(run_first=True, interval_minutes=15)
async def authenticate(run):
    data = {
        "grant_type": "password",
        "username": run.config.username,
        "password": run.config.api_key
    }
    url = f"{run.config.base_url}/Authenticate"
    response = await run.http.post(url, data=data)
    token = response['access_token']
    run.headers = {"Authorization": f"Bearer {token}"}

@my_pipeline.task(main=True)
async def fetch_data(run):
    data = await run.http.get_offset_paginated(f"{run.config.base_url}/DataEndpoint", headers=run.headers)
    df = DataFrame(data).collect()
    await run.db.write(df, 'mydatabase.data_table', primary_keys=['data_id'])

@my_pipeline.task(main=True)
async def fetch_processes(run):
    data = await run.http.get_offset_paginated(f"{run.config.base_url}/ProcessEndpoint", headers=run.headers)
    processed_data = ProcessedData(data, infer_schema_length=None).collect()
    await run.db.write(processed_data, 'mydatabase.processed_data', primary_keys=['process_id'])

if __name__ == "__main__":
    config = Config(
        db_url=DB,
        raise_errors=True,
        http_per_second=100
    )
    my_pipeline(config)
```

### Database Operations

Piper provides robust support for database operations, including upserts and transactions. Here's an example of how to use Piper to write data to a PostgreSQL database:

```python
import polars as pl
from piper.database import PostgresDB

async def write_to_db():
    db = PostgresDB(url="postgres://user:password@localhost:5432/mydatabase")
    await db.connect()
    
    df = pl.DataFrame({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"]
    })
    
    await db.write(df, "public.my_table", if_exists="UPSERT", primary_keys=["id"])
    await db.close()

# Run the function
import asyncio
asyncio.run(write_to_db())
```

### HTTP Client Usage

Piper includes an HTTP client with built-in rate limiting and logging. Here's an example of how to use it to make API requests:

```python
from piper.http import HTTPClient
from piper.run import Run, Config

async def fetch_data():
    config = Config(http_per_second=10)
    run = Run(config=config)
    http_client = HTTPClient(run)
    
    async with http_client.get_session() as session:
        response = await http_client.get("https://api.example.com/data")
        print(response)

# Run the function
import asyncio
asyncio.run(fetch_data())
```

## Advanced Configuration

Piper allows for advanced configuration through the `Config` class. You can customize various aspects of the pipeline, such as database URL, HTTP concurrency limits, and more:

```python
from piper.run import Config

config = Config(
    db_url="postgres://user:password@localhost:5432/mydatabase",
    http_concurrency_limit=50,
    http_per_second=20,
    raise_errors=True,
    lock_pipeline=True,
    tasks=["fetch_data", "fetch_processes"]
)
```

## Logging and Monitoring

Piper provides extensive logging and monitoring capabilities to help you track the execution of your pipelines and tasks. Logs are stored in the database and can be queried for analysis:

```python
from piper.logger import LOGGER

LOGGER.info("Pipeline started")
LOGGER.error("An error occurred")
```

For more detailed examples and use cases, please refer to the [official documentation](https://piper-docs.example.com). -->