from piper import Pipeline, Config, task
import os
import asyncio
from schemas import Projects, ProcessInstances, ProcessTypes
import logging

logging.basicConfig(level=logging.INFO)

class EBuilderConfig(Config):
    api_key: str
    base_url: str
    username: str

class EBuilderAPI(Pipeline):
    config: EBuilderConfig
    name = "ebuilder"

    @task(auth_expiration=15)
    async def get_token(self):
        data = {
            "grant_type": "password",
            "username": self.config.username,
            "password": self.config.api_key
        }
        url = os.path.join(self.config.base_url, "Authenticate")
        response = await self.http.post(url, data=data)
        token = response['access_token'] 
        self.headers = {"Authorization": f"Bearer {token}"}

    @task
    async def projects(self):
        data = await self.http.get_offset_paginated(os.path.join(self.config.base_url, "Projects"), headers=self.headers)
        df = Projects(data).collect()
        await self.upsert_df(df, 'projects', ['project_id'])
        
    @task
    async def processes(self):
        data = await self.http.get_offset_paginated(os.path.join(self.config.base_url, "ProcessTypes"), headers=self.headers)
        process_types = ProcessTypes(data, infer_schema_length=None).collect()
        await self.upsert_df(process_types, 'process_types', ['process_id'])
        data = []
        tasks = [
            self.http.get_offset_paginated(os.path.join(self.config.base_url, f"ProcessTypes/{process}/Instances"), data_path="details", headers=self.headers)
            for process in process_types['process_id']
        ]
        instances = await asyncio.gather(*tasks)
        [data.extend(item) for item in instances]
        instances = ProcessInstances(data, infer_schema_length=None).collect()
        await self.upsert_df(instances, 'process_instances', ['instance_id'])
        

def run_pipeline():
    config = EBuilderConfig(
        concurrency=10,
        api_key="c2cb07f243f2434cb3a01898ab363190",
        base_url="https://api2.e-builder.net/api/v2",
        username="r.albuja"
    )
    pipeline = EBuilderAPI(config)

    asyncio.run(pipeline.run('projects'))

if __name__ == "__main__":
    run_pipeline()

