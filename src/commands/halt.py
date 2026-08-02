import sys
from src.db import get_connection, insert_semephore, close_connection
import src.constants as const

def handle_halt(args):
    db_path = args.db_path
    conn = get_connection(db_path)
    
    if args.job_id:
        sem_name = const.SEMEPHORE_HALT_JOB_TEMPLATE.format(job_id=args.job_id)
        insert_semephore(conn, sem_name)
        print(f"Halt semaphore '{sem_name}' inserted for job ID {args.job_id}.")
    else:
        insert_semephore(conn, const.SEMEPHORE_HALT)
        print(f"Global halt semaphore '{const.SEMEPHORE_HALT}' inserted for active migration.")
        
    close_connection(conn)
