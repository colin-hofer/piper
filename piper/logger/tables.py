        
HTTP_LOG = """
    CREATE TABLE IF NOT EXISTS logs.http (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    pipeline TEXT NOT NULL,
    config_id TEXT,
    run_id TEXT,
    method TEXT,
    task TEXT,
    status_code INTEGER,
    url TEXT,
    message TEXT,
    duration NUMERIC
    );
    """
    
TASK_LOG = """
    CREATE TABLE IF NOT EXISTS logs.task (
    id TEXT PRIMARY KEY,
    run_id TEXT,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    pipeline TEXT NOT NULL,
    config_id TEXT,
    task TEXT,
    status TEXT,
    message TEXT,
    duration NUMERIC
    );
    """
    
LOG_TABLES = [HTTP_LOG, TASK_LOG]