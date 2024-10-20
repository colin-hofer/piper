import asyncio
from piper import Config, Run, Pipeline, PostgresDB
from pipelines import ebuilder, catfacts

async def run_pipeline():
    await asyncio.gather(
        ebuilder.run(
            Config(
                concurrency=50,
                api_key="c2cb07f243f2434cb3a01898ab363190",
                base_url="https://api2.e-builder.net/api/v2",
                username="r.albuja",
                raise_errors=True,
                tasks=['projects'],
                rate_limit_per_second=100
            )
        ),
        catfacts.run(
            Config(
                concurrency=50,
                rate_limit_per_second=50,
                raise_errors=True
            )
        )
    )

if __name__ == "__main__":
    asyncio.run(run_pipeline())

