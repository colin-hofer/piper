from piper import Pipeline, Run, Config
import time

pipeline = Pipeline("Test Pipeline", config_model=Config)


@pipeline.task(main=True)
def main_task(run: Run):
    
    run.logger.info("Hello World!")
    # run.logger.info(f"Config: {run.config}")

pipeline()

