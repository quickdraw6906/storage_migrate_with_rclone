import sys
from src.db import get_connection, get_active_migration, abort_migration, insert_semephore, close_connection
import src.constants as const

def handle_abort(args):
    db_path = args.db_path
    conn = get_connection(db_path)
    
    active = get_active_migration(conn)
    if not active:
        print("No active migration found to abort.")
        close_connection(conn)
        return
        
    migration_id = active['id']
    print(f"Aborting active migration ID {migration_id}...")
    
    # Perform abort in database (updates migration & sets jobs to halted/aborted)
    abort_migration(conn, migration_id)
    
    # Insert global halt semaphore to signal running processes to terminate immediately
    insert_semephore(conn, const.SEMEPHORE_HALT)
    
    print(f"Migration ID {migration_id} has been aborted. Halt signal dispatched to all workers.")
    close_connection(conn)
