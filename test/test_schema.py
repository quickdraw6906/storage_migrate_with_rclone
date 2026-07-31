import os
import sqlite3

# Locate database_cre.sql relative to the project root
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sql_path = os.path.join(project_root, 'setup', 'database_cre.sql')

try:
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = sqlite3.connect(':memory:')
    cursor = conn.cursor()
    cursor.executescript(sql)
    print("Verification SUCCESS")
except Exception as e:
    print(f"Verification FAILED: {e}")
