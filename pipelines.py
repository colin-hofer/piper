"""
Piper v0.3

1. Simple to use: creating new pipelines is easy.
2. Robust: runs and requests are logged, exceptions in tasks are caught and logged
3. Asynchronous: all operations run asynchronously wherever possible to maximize performance
4. Versitile: decorators for functions that handle special tasks like fetching and refreshing tokens or initializing a connection
5. Fast: speed is paramout - designed to execute runs as fast as possible
6. Modular: decorated pipeline tasks should be independant so specific tasks can be run when necessary instead of the entire pipeline
"""
from piper import Pipeline, Run, Config
from testing.schemas import Projects, ProcessInstances, ProcessTypes
import asyncio
import os


ebuilder = Pipeline("EBuilder")

@ebuilder.task(run_first=True, interval_minutes=15)
async def get_token(run: Run):
    
    data = {
        "grant_type": "password",
        "username": run.config.username,
        "password": run.config.api_key
    }
    url = os.path.join(run.config.base_url, "Authenticate")
    response = await run.http.post(url, data=data)
    token = response['access_token'] 
    run.headers = {"Authorization": f"Bearer {token}"}

@ebuilder.task(main=True)
async def projects(run: Run):
    data = await run.http.get_offset_paginated(os.path.join(run.config.base_url, "Projects"), headers=run.headers)
    df = Projects(data).collect()
    await run.db.write(df, 'ebuilder.projects', primary_keys=['project_id'])
    
@ebuilder.task(main=True)
async def processes(run: Run):
    data = await run.http.get_offset_paginated(os.path.join(run.config.base_url, "ProcessTypes"), headers=run.headers)
    process_types = ProcessTypes(data, infer_schema_length=None).collect()
    await run.db.write(process_types, 'ebuilder.process_types', primary_keys=['process_id'])
    data = []
    tasks = [
        run.http.get_offset_paginated(os.path.join(run.config.base_url, f"ProcessTypes/{process}/Instances"), data_path="details", headers=run.headers)
        for process in process_types['process_id']
    ]
    instances = await asyncio.gather(*tasks)
    [data.extend(item) for item in instances]
    instances = ProcessInstances(data, infer_schema_length=None).collect()
    await run.db.write(instances, 'ebuilder.process_instances', primary_keys=['instance_id'])
    

catfacts = Pipeline("Cat Facts")



@catfacts.task()
async def get_some_facts(run: Run, amount: int):
    await asyncio.gather(*[run.http.get('https://catfact.ninja/facts') for n in range(amount)])

@catfacts.task(main=True)
async def do_thing(run: Run):
    tasks = []
    amount = 1
    for n in range(5):
        amount += 1
        tasks.append(get_some_facts(run, amount)) 
    await asyncio.gather(*tasks)