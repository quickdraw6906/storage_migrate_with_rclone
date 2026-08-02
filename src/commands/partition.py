import sys
import os
from datetime import datetime
from src.db import (
    get_connection,
    get_active_migration,
    abort_migration,
    insert_migration,
    insert_job,
    get_bucket_assignments,
    bulk_insert_job_files,
    update_migration,
    close_connection,
    copy_files_to_new_migration,
)

def handle_partition(args):
    db_path = args.db_path
    conn = get_connection(db_path)
    try:
        # 1. Determine if we are running from init or directly from CLI
        migration_id = getattr(args, "migration_id", None)
        
        exclude_id = None
        if migration_id is None:
            # Called directly by user: we need to find and abort active migration, then create a new one
            active = get_active_migration(conn)
            if not active:
                print("Error: No active migration found to re-partition.")
                sys.exit(1)
                
            print(f"Aborting active migration ID {active['id']} for re-partitioning...")
            abort_migration(conn, active['id'])
            
            print("Creating a new migration run for re-partitioned jobs...")
            migration_id = insert_migration(
                conn,
                masterfilelist_filepath=active['masterfilelist_filepath'],
                source=active['source'],
                destination=active['destination'],
                verbose=active['verbose'],
                max_job_retries=active['max_job_retries']
            )
            exclude_id = active['id']
            
            # Copy file records from the aborted migration to the new migration inside transaction
            copy_files_to_new_migration(conn, migration_id, exclude_id)
            
            # Create new migration directory
            timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
            migrations_dir = os.environ.get("MIGRATIONS_DIR", "migrations")
            migration_dir = os.path.join(migrations_dir, f"migration.{migration_id}.{timestamp}")
            os.makedirs(migration_dir, exist_ok=True)
            update_migration(conn, migration_id, log_dir=migration_dir)
            print(f"Created new migration directory: {migration_dir}")
        
        # 2. Get bucket assignments
        print("Running dynamic bucket query...")
        assignments = get_bucket_assignments(conn, migration_id, args.processes, exclude_migration_id=exclude_id)
        if not assignments:
            print("No files remain to be partitioned.")
            return
            
        # Group by bucket
        buckets = {}
        for row in assignments:
            b = row['bucket']
            if b not in buckets:
                buckets[b] = []
            buckets[b].append((row['file_id'], row['basename'], row['path'], row['size_bytes_source']))
            
        # 3. Create N job rows and assign job_files
        print(f"Creating {len(buckets)} job partitions in database...")
        for b_idx in range(args.processes):
            files_in_bucket = buckets.get(b_idx, [])
            if not files_in_bucket:
                continue
                
            # Insert job record
            job_id = insert_job(conn, migration_id, is_dryrun=0)
            
            # Prepare job_file bulk records
            job_files_rows = []
            total_bytes = 0
            for file_id, basename, path, size_bytes in files_in_bucket:
                # Reconstruct the full filepath
                # If path is empty, filepath is just basename, otherwise path/basename
                filepath = os.path.join(path, basename) if path else basename
                job_files_rows.append((job_id, file_id, filepath, filepath))
                total_bytes += size_bytes or 0
                
            # Bulk insert
            bulk_insert_job_files(conn, job_files_rows)
            print(f"  Created Job ID {job_id} with {len(job_files_rows)} files ({total_bytes} bytes).")
            
        print("Partitioning complete.")
    finally:
        close_connection(conn)
