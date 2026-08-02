import csv
import os
import time
import sys
from datetime import datetime
from src.db import (
    create_database,
    get_connection,
    get_active_migration,
    abort_migration,
    insert_migration,
    bulk_insert_files,
    update_migration,
    close_connection,
)
from src.commands.partition import handle_partition

def handle_init(args):
    db_path = args.db_path
    
    # 1. Ensure database exists
    if not os.path.exists(db_path):
        print(f"Database file '{db_path}' does not exist. Creating from schema...")
        create_database(db_path)
    
    conn = get_connection(db_path)
    
    try:
        # 2. Check for active migrations
        try:
            active = get_active_migration(conn)
            if active:
                if args.force:
                    print(f"Aborting active migration ID {active['id']} as --force was specified...")
                    abort_migration(conn, active['id'])
                else:
                    print(f"Error: An active migration (ID {active['id']}) is currently in progress.")
                    print("Use --force to abort the active migration and start a new one.")
                    sys.exit(1)
        except Exception as e:
            # If querying active migration fails (e.g. schema changed/corrupt), drop and recreate under force
            if args.force:
                print(f"Database query failed ({e}). Recreating database file '{db_path}'...")
                close_connection(conn)
                if os.path.exists(db_path):
                    os.remove(db_path)
                create_database(db_path)
                conn = get_connection(db_path)
            else:
                print(f"Error connecting to database or reading schema: {e}")
                print("If the schema has changed, run with --force to recreate the database.")
                sys.exit(1)

        # 3. Create migration row
        print("Creating migration record in database...")
        migration_id = insert_migration(
            conn,
            masterfilelist_filepath=args.master_file_list,
            source=args.source,
            destination=args.destination,
            verbose=int(args.verbose),
            max_job_retries=args.max_job_retries
        )
        
        # Store migration_id on args so partition command can access it
        args.migration_id = migration_id

        # 4. Load master file list
        master_path = args.master_file_list
        if not os.path.exists(master_path):
            print(f"Error: Master file list '{master_path}' not found.")
            sys.exit(1)
            
        print(f"Loading master file list from '{master_path}'...")
        batch_size = 50000
        rows_batch = []
        total_loaded = 0
        total_skipped_dirs = 0
        
        with open(master_path, 'r', newline='', encoding='utf-8') as f:
            reader = csv.reader(f)
            for line_num, row in enumerate(reader, 1):
                if not row:
                    continue
                # Row format: size, filepath, modtime
                if len(row) < 2:
                    print(f"Warning: Skipping malformed line {line_num} in file list: {row}")
                    continue
                    
                try:
                    size_bytes_source = int(row[0])
                except ValueError:
                    # If first row contains headers (e.g. size,path,modified), skip it
                    if line_num == 1:
                        continue
                    print(f"Warning: Skipping line {line_num} with invalid size value: {row[0]}")
                    continue
                    
                filepath = row[1]
                modtime = row[2] if len(row) > 2 else ""
                
                # Skip directories (size = -1)
                if size_bytes_source == -1:
                    total_skipped_dirs += 1
                    continue
                    
                basename = os.path.basename(filepath)
                path = os.path.dirname(filepath)
                
                rows_batch.append((migration_id, filepath, basename, path, modtime, size_bytes_source))
                
                if len(rows_batch) >= batch_size:
                    bulk_insert_files(conn, rows_batch)
                    total_loaded += len(rows_batch)
                    rows_batch = []
                    print(f"Loaded {total_loaded} files...")
                    
            if rows_batch:
                bulk_insert_files(conn, rows_batch)
                total_loaded += len(rows_batch)
                
        print(f"Master file list load complete. Loaded: {total_loaded} files. Skipped: {total_skipped_dirs} directories.")

        # 5. Create migration run directory
        timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
        migrations_dir = os.environ.get("MIGRATIONS_DIR", "migrations")
        migration_dir = os.path.join(migrations_dir, f"migration.{migration_id}.{timestamp}")
        os.makedirs(migration_dir, exist_ok=True)
        update_migration(conn, migration_id, log_dir=migration_dir)
        args.migration_dir = migration_dir
        print(f"Created migration directory: {migration_dir}")
        
        # 6. Call partition internally
        print(f"Partitioning files into {args.processes} jobs...")
        handle_partition(args)
        
        print(f"Initialization complete. Migration ID: {migration_id}")
    finally:
        close_connection(conn)
