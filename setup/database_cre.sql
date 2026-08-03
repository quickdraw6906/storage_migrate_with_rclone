CREATE TABLE semaphore (
    -- Supported semaphores: halt, halt__jobid__{#}
    semaphore_name VARCHAR NOT NULL
);
-- Content hash algo:
-- https://www.dropbox.com/developers/reference/content-hash?_tk=guides_lp&_ad=deepdive3&_camp=content_hash
CREATE TABLE file (
    -- File table used only to partition the directories (create rows in job_directory) for processing
    id INTEGER PRIMARY KEY,
    migration_id INTEGER NOT NULL,
    filepath VARCHAR NOT NULL,
    -- Line read from migration.masterfilelist_filepath
    basename VARCHAR,
    -- Base name from POST to api.dropboxapi.com/2/files/list_folder
    path VARCHAR,
    -- If a duplicate of a file in a canonical path, store the duplicate in the same directory as the canonical
    -- file. This lets an operator quicky pick one of many duplicates to keep and delete the others.
    -- Note: The basename will need to be modified to add "(x)" at the end to disambiguate.
    redirect_path VARCHAR,
    modifed_at VARCHAR,
    -- TS when added, from POST to api.dropboxapi.com/2/files/list_folder
    size_bytes_source INTEGER,
    -- From POST to api.dropboxapi.com/2/files/list_folder
    created_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- ISO DATETIME IN UTC 
    updated_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP, -- ISO DATETIME IN UTC
    FOREIGN KEY (migration_id) REFERENCES migration(id)
);
CREATE TABLE migration (
    id INTEGER PRIMARY KEY,
    masterfilelist_filepath VARCHAR NOT NULL,
    -- Program param: `filepath` (list of files to migrate)
    source VARCHAR NOT NULL,
    -- Source rclone remote (e.g. 'dropbox' or 'dropbox:/subfolder')
    destination VARCHAR NOT NULL,
    -- Destination rclone remote (e.g. 'drive' or 'drive:/subfolder')
    verbose INTEGER NOT NULL DEFAULT 0,
    log_dir VARCHAR NOT NULL,
    status VARCHAR NOT NULL DEFAULT 'created' CHECK (
        status IN (
            'created',
            -- Created and waiting to be run
            'spawing_jobs',
            -- Spawned off and process running
            'monitoring',
            -- Monitoring/polling running jobs
            'halted',
            -- Halted due to `halt`
            'completed',
            -- Completed successfully
            'failed'
        )
    ),
    max_job_retries INT NOT NULL DEFAULT 10,
    started_at VARCHAR,
    restarted_at VARCHAR,
    failed_at VARCHAR,
    failed_reason VARCHAR,
    -- Exception message and stack trace
    halted_at VARCHAR,
    completed_at VARCHAR,
    is_aborted INTEGER NOT NULL DEFAULT 0,
    -- Rerunning program creates new migration if one
    aborted_at VARCHAR,
    created_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE job (
    id INTEGER PRIMARY KEY,
    migration_id INTEGER NOT NULL,
    is_dryrun INTEGER NOT NULL DEFAULT 0,
    status VARCHAR NOT NULL DEFAULT 'created' CHECK (
        status IN (
            'created',
            'queued',
            -- If # jobs > --processes, wait here until a spot opens up.
            'spawning',
            -- Being prepared for execution by main process
            'transfering',
            -- Spawned off and process running
            'halted',
            -- Halted due to `halt` or `halt_jobid{job.id}`
            'completed',
            -- Completed successfully
            'failed'
        )
    ),
    tries INTEGER NOT NULL DEFAULT 0,
    rclone_command VARCHAR,
    log_filepath VARCHAR NOT NULL,
    started_at VARCHAR,
    restarted_at VARCHAR,
    completed_at VARCHAR,
    halted_at VARCHAR,
    failed_at VARCHAR,
    failed_reason VARCHAR,
    -- Exception message and stack trace
    aborted_at VARCHAR,
    created_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (migration_id) REFERENCES migration(id)
);
CREATE TABLE job_file (
    -- rclone works off directories not files
    id INTEGER PRIMARY KEY,
    job_id INTEGER NOT NULL,
    file_id INTEGER NOT NULL,
    source_filepath VARCHAR NOT NULL,
    destination_filepath VARCHAR NOT NULL,
    destination_size_bytes INTEGER,
    status VARCHAR NOT NULL DEFAULT 'created' CHECK (
        status IN (
            'created',
            'started',
            'transfering',
            -- Spawned off and process running
            'halted',
            -- Halted due to `halt` or `halt_jobid{job.id}`
            'completed',
            -- Completed successfully
            'failed'
        )
    ),
    tries INTEGER NOT NULL DEFAULT 0,
    started_at VARCHAR,
    halted_at VARCHAR,
    failed_at VARCHAR,
    failed_reason VARCHAR,
    -- Exception message and stack trace
    completed_at VARCHAR,
    aborted_at VARCHAR,
    created_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (job_id) REFERENCES job(id),
    FOREIGN KEY (file_id) REFERENCES file(id)
);
-- Metric configuration constants: 
--    METRIC_GENERATE_INTERVAL_SECONDS (controls how often metrics are generated)
--    LOG_SQL_LONG_WRITE_THRESHOLD_MS (if a SQL operation blocked for longer than this, insert into this table)
-- Metrics: 
--    General Metrics:
--        migration_run_seconds
--        job_run_seconds
--    Performance Metrics:
--        sql_long_write__increment_tries
--        sql_long_write__status_update
--    Periodic Metrics:
--        avg_xfer_bytes_sec
CREATE TABLE perf_metric(
    id INTEGER PRIMARY KEY,
    migration_id INTEGER NOT NULL,
    job_id INTEGER,
    generated_at VARCHAR NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- ISO DATETIME IN UTC
    metric_name VARCHAR,
    -- ex: "long_write__increment_tries", "long_write__status_update", "avg_xfer_bytes_sec"
    metric FLOAT NOT NULL,
    FOREIGN KEY (migration_id) REFERENCES migration(id),
    FOREIGN KEY (job_id) REFERENCES job(id)
);

CREATE INDEX IF NOT EXISTS idx_file_migration_id ON file(migration_id);
CREATE INDEX IF NOT EXISTS idx_job_file_file_id ON job_file(file_id);
CREATE INDEX IF NOT EXISTS idx_job_file_job_id ON job_file(job_id);
CREATE INDEX IF NOT EXISTS idx_job_file_status_file_id ON job_file(status, file_id);