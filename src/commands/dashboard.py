import os
import sys
import sqlite3
import time
from typing import List, Dict, Any, Optional

import dash
from dash import html, dcc, Input, Output, State, MATCH, ALL, callback_context
import dash_bootstrap_components as dbc
import plotly.graph_objects as go

import src.db as db
import src.constants as const

# Custom styling is loaded automatically from assets/dashboard.css

def format_size(bytes_val: float) -> str:
    if bytes_val is None:
        bytes_val = 0.0
    if bytes_val < 1024:
        return f"{bytes_val} B"
    kb = bytes_val / 1024.0
    if kb < 1024:
        return f"{kb:.2f} KB"
    mb = kb / 1024.0
    if mb < 1024:
        return f"{mb:.2f} MB"
    gb = mb / 1024.0
    if gb < 1024:
        return f"{gb:.2f} GB"
    tb = gb / 1024.0
    return f"{tb:.2f} TB"

def format_duration(seconds: float) -> str:
    if seconds is None or seconds <= 0:
        return "0s"
    if seconds < 60:
        return f"{int(seconds)}s"
    minutes = seconds / 60.0
    if minutes < 60:
        return f"{int(minutes)}m"
    hours = minutes / 60.0
    rem_minutes = int(minutes) % 60
    return f"{int(hours)}h {rem_minutes}m"

def format_bytes_per_sec(bytes_sec: float) -> str:
    if bytes_sec is None or bytes_sec < 0:
        return "0 B/s"
    if bytes_sec < 1024:
        return f"{bytes_sec:.1f} B/s"
    kb_sec = bytes_sec / 1024.0
    if kb_sec < 1024:
        return f"{kb_sec:.1f} KB/s"
    mb_sec = kb_sec / 1024.0
    return f"{mb_sec:.1f} MB/s"

def read_log_file(filepath: str) -> str:
    if not filepath or not os.path.exists(filepath):
        return f"Log file not found at local path:\n{filepath}\n\nNote: If this was run in another directory, ensure the log folder matches."
    try:
        with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
            return f.read()
    except Exception as e:
        return f"Error reading log file: {str(e)}"

def get_job_limit_count(filepath: str) -> int:
    if not filepath or not os.path.exists(filepath):
        return 0
    try:
        count = 0
        with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                if "Trying again in" in line:
                    count += 1
        return count
    except Exception:
        return 0

def get_chunk_sums(filepath: str) -> Dict[str, int]:
    import json
    import re
    sums = {}
    if not filepath or not os.path.exists(filepath):
        return sums
    try:
        with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                if "Sending chunk" in line:
                    try:
                        data = json.loads(line)
                        msg = data.get("msg", "")
                        if msg and msg.startswith("Sending chunk"):
                            obj = data.get("object")
                            if obj:
                                match = re.search(r'Sending chunk \d+ length (\d+)', msg)
                                if match:
                                    length = int(match.group(1))
                                    sums[obj] = sums.get(obj, 0) + length
                    except Exception:
                        pass
        return sums
    except Exception:
        return sums

def sort_files(files: List[Dict[str, Any]], col: str, asc: bool) -> List[Dict[str, Any]]:
    # Sort files list in place (or return sorted copy)
    if col in ('source_filepath', 'destination_filepath', 'status'):
        files.sort(key=lambda x: str(x.get(col, '')).lower(), reverse=not asc)
    else:
        files.sort(key=lambda x: x.get(col, 0), reverse=not asc)
    return files

def get_active_transfers_from_log(log_path: str) -> Dict[str, Dict[str, Any]]:
    import json
    import re
    from datetime import datetime
    transfers = {}
    if not log_path or not os.path.exists(log_path):
        return transfers
    try:
        with open(log_path, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                if "Sending chunk" in line:
                    try:
                        data = json.loads(line)
                        msg = data.get("msg", "")
                        if msg and msg.startswith("Sending chunk"):
                            obj = data.get("object")
                            time_str = data.get("time")
                            if obj and time_str:
                                match = re.search(r'Sending chunk \d+ length (\d+)', msg)
                                if match:
                                    length = int(match.group(1))
                                    clean_time = time_str[:19]
                                    dt = datetime.fromisoformat(clean_time)
                                    
                                    if obj not in transfers:
                                        transfers[obj] = {
                                            'first_time': dt,
                                            'last_time': dt,
                                            'transferred_bytes': length,
                                            'start_str': clean_time.replace('T', ' ')
                                        }
                                    else:
                                        transfers[obj]['last_time'] = dt
                                        transfers[obj]['transferred_bytes'] += length
                    except Exception:
                        pass
    except Exception:
        pass
    return transfers


# ----------------- DB HELPERS -----------------

def get_migrations_list(db_path: str) -> List[Dict[str, Any]]:
    conn = db.get_connection(db_path)
    try:
        cursor = conn.execute(
            "SELECT id, source, destination, status, created_at FROM migration ORDER BY id DESC"
        )
        rows = cursor.fetchall()
        return [dict(r) for r in rows]
    except Exception:
        return []
    finally:
        db.close_connection(conn)

def get_migration_details(db_path: str, migration_id: int) -> Optional[Dict[str, Any]]:
    conn = db.get_connection(db_path)
    try:
        cursor = conn.execute(
            "SELECT * FROM migration WHERE id = ?", (migration_id,)
        )
        row = cursor.fetchone()
        return dict(row) if row else None
    except Exception:
        return None
    finally:
        db.close_connection(conn)

def get_overall_stats(db_path: str, migration_id: int) -> Dict[str, Any]:
    conn = db.get_connection(db_path)
    try:
        # 1. Get totals directly from file table (lightweight index-friendly scan)
        row_totals = conn.execute(
            """
            SELECT COUNT(id) as total_files, SUM(size_bytes_source) as total_size
            FROM file
            WHERE migration_id = ?
            """,
            (migration_id,)
        ).fetchone()
        
        total_files = row_totals['total_files'] or 0
        total_size = row_totals['total_size'] or 0

        # 2. Get completed and failed file stats from job_file
        row_stats = conn.execute(
            """
            SELECT 
                COUNT(CASE WHEN file_status = 'completed' THEN 1 END) as completed_files,
                SUM(CASE WHEN file_status = 'completed' THEN size_bytes_source ELSE 0 END) as completed_size,
                COUNT(CASE WHEN file_status = 'failed' THEN 1 END) as failed_files,
                SUM(CASE WHEN file_status = 'failed' THEN size_bytes_source ELSE 0 END) as failed_size
            FROM (
                SELECT 
                    f.id,
                    f.size_bytes_source,
                    CASE 
                        WHEN SUM(CASE WHEN jf.status = 'completed' THEN 1 ELSE 0 END) > 0 THEN 'completed'
                        WHEN SUM(CASE WHEN jf.status = 'failed' THEN 1 ELSE 0 END) > 0 THEN 'failed'
                        WHEN SUM(CASE WHEN jf.status = 'halted' THEN 1 ELSE 0 END) > 0 THEN 'halted'
                        ELSE 'pending'
                    END as file_status
                FROM file f
                LEFT JOIN job_file jf ON f.id = jf.file_id
                WHERE f.migration_id = ?
                GROUP BY f.id
            )
            """,
            (migration_id,)
        ).fetchone()

        completed_files = row_stats['completed_files'] or 0
        completed_size = row_stats['completed_size'] or 0
        failed_files = row_stats['failed_files'] or 0
        failed_size = row_stats['failed_size'] or 0

        return {
            'total_files': total_files,
            'total_size': total_size,
            'completed_files': completed_files,
            'completed_size': completed_size,
            'failed_files': failed_files,
            'failed_size': failed_size
        }
    except Exception:
        return {
            'total_files': 0,
            'total_size': 0,
            'completed_files': 0,
            'completed_size': 0,
            'failed_files': 0,
            'failed_size': 0
        }
    finally:
        db.close_connection(conn)

def get_jobs_list(db_path: str, migration_id: int) -> List[Dict[str, Any]]:
    conn = db.get_connection(db_path)
    try:
        # Query jobs and join status information
        cursor = conn.execute(
            """
            SELECT j.*,
                (SELECT COUNT(*) FROM job_file WHERE job_id = j.id) as total_files,
                (SELECT COUNT(*) FROM job_file WHERE job_id = j.id AND status = 'completed') as completed_files,
                (SELECT COUNT(*) FROM job_file WHERE job_id = j.id AND status = 'failed') as failed_files
            FROM job j
            WHERE j.migration_id = ?
            ORDER BY j.id ASC
            """,
            (migration_id,)
        )
        jobs = [dict(r) for r in cursor.fetchall()]
        
        # Attach speed and ETA for active transferring jobs
        for job in jobs:
            job_id = job['id']
            if job['status'] == 'transfering':
                # Get transfer rate
                rate_cursor = conn.execute(
                    """
                    SELECT metric FROM perf_metric
                    WHERE job_id = ? AND metric_name = 'avg_xfer_bytes_sec'
                    ORDER BY id DESC LIMIT 1
                    """,
                    (job_id,)
                )
                rate_row = rate_cursor.fetchone()
                speed = rate_row['metric'] if rate_row else None
                job['speed'] = speed
                
                if speed and speed > 0:
                    # Get remaining bytes
                    rem_cursor = conn.execute(
                        """
                        SELECT SUM(f.size_bytes_source) FROM job_file jf
                        JOIN file f ON jf.file_id = f.id
                        WHERE jf.job_id = ? AND jf.completed_at IS NULL
                        """,
                        (job_id,)
                    )
                    rem_row = rem_cursor.fetchone()
                    rem_bytes = rem_row[0] if rem_row and rem_row[0] is not None else 0
                    job['eta_sec'] = rem_bytes / speed
                else:
                    job['eta_sec'] = None
            else:
                job['speed'] = None
                job['eta_sec'] = None
                
        return jobs
    except Exception:
        return []
    finally:
        db.close_connection(conn)

def get_job_file_details(db_path: str, job_id: int) -> List[Dict[str, Any]]:
    conn = db.get_connection(db_path)
    try:
        cursor = conn.execute(
            """
            SELECT jf.source_filepath, jf.destination_filepath, jf.status, 
                   f.size_bytes_source, jf.tries, jf.completed_at, jf.failed_reason
            FROM job_file jf
            JOIN file f ON jf.file_id = f.id
            WHERE jf.job_id = ?
            ORDER BY jf.id ASC
            """,
            (job_id,)
        )
        return [dict(r) for r in cursor.fetchall()]
    except Exception:
        return []
    finally:
        db.close_connection(conn)

def get_job_distribution_data(db_path: str, migration_id: int) -> List[Dict[str, Any]]:
    conn = db.get_connection(db_path)
    try:
        cursor = conn.execute(
            """
            SELECT 
                j.id as job_id,
                (SELECT COUNT(*) FROM job_file WHERE job_id = j.id) as total_files,
                (SELECT COALESCE(SUM(f.size_bytes_source), 0) FROM job_file jf 
                 JOIN file f ON jf.file_id = f.id WHERE jf.job_id = j.id) as total_bytes
            FROM job j
            WHERE j.migration_id = ?
            ORDER BY j.id ASC
            """,
            (migration_id,)
        )
        return [dict(r) for r in cursor.fetchall()]
    except Exception:
        return []
    finally:
        db.close_connection(conn)

# ----------------- MAIN APP LAUNCHER -----------------

def handle_dashboard(args):
    db_path = os.path.abspath(args.db_path)
    port = getattr(args, "port", 8050)
    host = getattr(args, "host", "127.0.0.1")
    
    print(f"Starting Dash monitoring dashboard...")
    print(f"Database source: {db_path}")
    print(f"Server address:  http://{host}:{port}")
    
    # Locate the assets directory at the project root
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    assets_folder = os.path.join(project_root, "assets")

    app = dash.Dash(
        __name__,
        assets_folder=assets_folder,
        external_stylesheets=[dbc.themes.DARKLY, "https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap"],
        suppress_callback_exceptions=True
    )
    app.title = "Cloud Migration Monitor"
    
    # ------------------ LAYOUT ------------------
    app.layout = html.Div([
        # Main container
        html.Div([
            # Dashboard Header Panel
            html.Div([
                # Title and top controls row
                html.Div([
                    html.H1("Cloud Migration Monitor", className="title-text"),
                    html.Div([
                        # Migration Selector
                        html.Div([
                            html.Label("Select Migration", className="control-label"),
                            dcc.Dropdown(
                                id='migration-picker',
                                options=[],
                                placeholder="Select a migration...",
                                clearable=False,
                                searchable=False,
                                className="dash-dropdown"
                            )
                        ], className="control-item"),
                        
                        # Refresh Interval Selector
                        html.Div([
                            html.Label("Refresh Interval", className="control-label"),
                            dcc.Dropdown(
                                id='refresh-interval-selector',
                                options=[
                                    {'label': 'Disabled', 'value': 0},
                                    {'label': 'Every 5s', 'value': 5000},
                                    {'label': 'Every 15s', 'value': 15000},
                                    {'label': 'Every 30s', 'value': 30000}
                                ],
                                value=30000,
                                clearable=False,
                                searchable=False,
                                className="dash-dropdown"
                            )
                        ], className="control-item"),
                        
                        # Force Refresh Button
                        html.Div([
                            html.Label("\u00a0", className="control-label"),
                            dbc.Button(
                                "Refresh",
                                id='force-refresh-btn',
                                color="indigo",
                                size="sm",
                                style={
                                    'backgroundColor': '#6366f1',
                                    'border': 'none',
                                    'borderRadius': '8px',
                                    'padding': '0.55rem 1.25rem',
                                    'fontWeight': '600',
                                    'marginTop': '0.1rem'
                                }
                            )
                        ], className="control-item"),
                        
                        # Halt Button
                        html.Div([
                            html.Label("\u00a0", className="control-label"),
                            dbc.Button(
                                "Halt",
                                id='halt-btn',
                                color="danger",
                                size="sm",
                                style={
                                    'backgroundColor': '#ef4444',
                                    'border': 'none',
                                    'borderRadius': '8px',
                                    'padding': '0.55rem 1.25rem',
                                    'fontWeight': '600',
                                    'marginTop': '0.1rem'
                                }
                            )
                        ], className="control-item")
                    ], className="controls-container")
                ], className="title-container"),
                
                # Overall Stats Row
                html.Div(id='overall-stats-banner', className="stats-banner"),

                # Collapsible Histogram Panel
                html.Div([
                    html.Div([
                        html.Span("Job Size Distributions (Histogram)", className="expand-title"),
                        html.Span("\u25bc", id="collapse-chevron", className="collapse-chevron")
                    ], id="histogram-collapse-toggle", className="collapse-toggle-btn"),
                    
                    dbc.Collapse([
                        html.Div([
                            # Dimension Selector
                            html.Div([
                                html.Span("Select Dimension:", className="selector-label"),
                                dcc.RadioItems(
                                    id='histogram-dimension',
                                    options=[
                                        {'label': 'Job Files', 'value': 'files'},
                                        {'label': 'Job Bytes', 'value': 'bytes'}
                                    ],
                                    value='files',
                                    inline=True,
                                    inputClassName="custom-radio-input",
                                    labelClassName="custom-radio-label",
                                    className="custom-radio-container"
                                )
                            ], className="selector-bar"),
                            
                            # Graph
                            dcc.Graph(
                                id='job-distribution-histogram',
                                config={'displayModeBar': False},
                                style={'height': '300px'}
                            )
                        ], className="collapse-body-content")
                    ], id="histogram-collapse", is_open=False)
                ], className="histogram-expand-panel"),

                # Collapsible Active Transfers Panel
                html.Div([
                    html.Div([
                        html.Span("Active Transfers", className="expand-title"),
                        html.Span("\u25bc", id="transfers-collapse-chevron", className="collapse-chevron")
                    ], id="transfers-collapse-toggle", className="collapse-toggle-btn"),
                    
                    dbc.Collapse([
                        html.Div(id="active-transfers-table-container", className="collapse-body-content")
                    ], id="transfers-collapse", is_open=False)
                ], className="histogram-expand-panel")
            ], className="glass-header"),
            
            # Jobs Grid Section
            html.Div(id='jobs-grid-container', className="jobs-grid"),
            
            # Background update interval
            dcc.Interval(
                id='refresh-interval',
                interval=30000,
                n_intervals=0
            ),
            
            # Invisible storage to keep track of selected migration ID
            dcc.Store(id='selected-migration-store'),
            dcc.Store(id='active-transfers-sort-store', data={'col': 'pct_complete', 'asc': False}),
            
            # Modals
            # 1. Log Viewer Modal
            dbc.Modal([
                dbc.ModalHeader([
                    dbc.ModalTitle(id="log-modal-title", style={'fontWeight': '700'}),
                    html.Button("\u00d7", id="close-log-modal", className="close-btn-custom")
                ], close_button=False),
                dbc.ModalBody([
                    html.Pre(id="log-modal-content", className="log-area"),
                    dcc.Interval(id="log-modal-refresh-interval", interval=5000, disabled=True),
                    dcc.Store(id="log-modal-job-id-store")
                ]),
                dbc.ModalFooter([
                    dbc.Button("Refresh", id="refresh-log-btn", color="primary", size="sm", className="mr-auto"),
                    dbc.Button("Close", id="close-log-modal-footer", color="secondary", size="sm")
                ])
            ], id="log-modal", size="lg", is_open=False),
            
            # 2. File Details Modal
            dbc.Modal([
                dbc.ModalHeader([
                    dbc.ModalTitle(id="files-modal-title", style={'fontWeight': '700'}),
                    html.Button("\u00d7", id="close-files-modal", className="close-btn-custom")
                ], close_button=False),
                dbc.ModalBody([
                    html.Div(id="files-modal-content", style={'maxHeight': '500px', 'overflowY': 'auto'}),
                    dcc.Store(id="files-modal-job-id-store"),
                    dcc.Store(id="files-modal-sort-store", data={'col': 'pct_complete', 'asc': False})
                ]),
                dbc.ModalFooter([
                    dbc.Button("Close", id="close-files-modal-footer", color="secondary", size="sm")
                ])
            ], id="files-modal", size="xl", is_open=False),

            # Footer
            html.Div([
                html.Div([
                    html.Span("Cloud Migration Monitor \u2014 v1.0", style={'fontWeight': '600', 'color': '#94a3b8'}),
                    html.Span([
                        html.Span("Status: Loading...", className="status-init"),
                        html.Span("Status: Ready", className="status-ready"),
                        html.Span("Status: Refreshing dashboard migration statistics...", className="status-loading-stats"),
                        html.Span("Status: Reading logs and parsing file progress...", className="status-loading-files"),
                        html.Span("Status: Scanning active transferring files...", className="status-loading-transfers")
                    ], id="dashboard-footer-status", className="footer-status"),
                    html.Span("Developer: Sean", style={'fontSize': '0.75rem', 'color': '#64748b'})
                ], className="footer-content")
            ], className="glass-footer")
            
        ], className="dashboard-container")
    ])
    
    # ------------------ CALLBACKS ------------------
    
    # 1. Update the migrations picker options list
    @app.callback(
        Output('migration-picker', 'options'),
        Output('migration-picker', 'value'),
        Input('force-refresh-btn', 'n_clicks'),
        State('migration-picker', 'value')
    )
    def populate_migrations(n_clicks, current_value):
        migrations = get_migrations_list(db_path)
        if not migrations:
            return [], None
            
        options = []
        for m in migrations:
            label = f"ID: {m['id']} | {m['source']} \u2192 {m['destination']} ({m['status']})"
            options.append({'label': label, 'value': m['id']})
            
        # Default to the first (latest) migration if none is selected, or if current selection is invalid
        if current_value is None or not any(opt['value'] == current_value for opt in options):
            return options, migrations[0]['id']
            
        return options, current_value

    # 2. Control interval rate (pauses automatic refresh when modals are open and restores it when closed)
    @app.callback(
        Output('refresh-interval', 'interval'),
        Output('refresh-interval', 'disabled'),
        Output('refresh-interval-selector', 'disabled'),
        Input('refresh-interval-selector', 'value'),
        Input('log-modal', 'is_open'),
        Input('files-modal', 'is_open')
    )
    def set_interval_rate(value, log_modal_open, files_modal_open):
        if value is None:
            value = 30000
            
        is_modal_open = bool(log_modal_open) or bool(files_modal_open)
        if is_modal_open:
            # Pause automatic refresh when a modal dialog is open
            return 30000, True, True
            
        # Re-enable when dialog is closed (unless it was already disabled by setting value to 0)
        if value == 0:
            return 30000, True, False
        return value, False, False

    # 3. Handle page updates (Stats banner and jobs cards grid)
    @app.callback(
        Output('overall-stats-banner', 'children'),
        Output('jobs-grid-container', 'children'),
        Input('migration-picker', 'value'),
        Input('refresh-interval', 'n_intervals'),
        Input('force-refresh-btn', 'n_clicks')
    )
    def update_dashboard_data(migration_id, n_intervals, n_clicks):
        if migration_id is None:
            return (
                html.Div("No migration selected.", style={'color': '#94a3b8'}),
                html.Div("Please select or initialize a migration run.")
            )
            
        # Get migration info
        mig = get_migration_details(db_path, migration_id)
        if not mig:
            return (
                html.Div("Migration record not found.", style={'color': '#ef4444'}),
                html.Div()
            )
            
        # Get overall Stats
        stats = get_overall_stats(db_path, migration_id)
        
        # Get Job Cards Details
        jobs = get_jobs_list(db_path, migration_id)
        
        # Calculate limit count for each job and sum them up
        job_limits = {}
        total_limit = 0
        for j in jobs:
            j_id = j['id']
            log_path = j.get('log_filepath')
            limit_count = get_job_limit_count(log_path)
            job_limits[j_id] = limit_count
            total_limit += limit_count
            
        # Calculate overall transfer percentage
        total_f = stats['total_files']
        comp_f = stats['completed_files']
        fail_f = stats['failed_files']
        pending_f = max(0, total_f - (comp_f + fail_f))
        
        progress_pct = (comp_f / total_f * 100.0) if total_f > 0 else 0.0
        
        # Estimate remaining time
        eta_seconds = None
        if mig['started_at'] and stats['completed_size'] > 0:
            try:
                from datetime import datetime
                started_dt = datetime.strptime(mig['started_at'], "%Y-%m-%d %H:%M:%S")
                now_dt = datetime.utcnow()
                elapsed_seconds = (now_dt - started_dt).total_seconds()
                if elapsed_seconds > 2:
                    speed = stats['completed_size'] / elapsed_seconds
                    remaining_bytes = max(0, stats['total_size'] - stats['completed_size'])
                    if speed > 0 and remaining_bytes > 0:
                        eta_seconds = remaining_bytes / speed
            except Exception:
                pass

        # Setup Status Indicators classes
        # 'created', 'spawing_jobs', 'monitoring', 'halted', 'completed', 'failed'
        state_class = "state-created"
        state_display = mig['status']
        if mig['status'] in ('monitoring', 'spawing_jobs'):
            state_class = "state-transferring"
            state_display = "transferring"
        elif mig['status'] == 'completed':
            state_class = "state-completed"
        elif mig['status'] == 'failed':
            state_class = "state-failed"
        elif mig['status'] == 'halted':
            state_class = "state-halted"
            
        # Formulate Overall Stats Layout
        stats_banner_children = [
            # State Badge + Details
            html.Div([
                html.Div(state_display, className=f"state-indicator {state_class}"),
                html.Div([
                    html.Div(f"From: {mig['source']}", style={'fontSize': '0.85rem', 'fontWeight': '500'}),
                    html.Div(f"To: {mig['destination']}", style={'fontSize': '0.85rem', 'color': '#94a3b8'}),
                    html.Div(f"Started: {mig['started_at'] or 'Not started'}", style={'fontSize': '0.75rem', 'color': '#64748b'})
                ], style={'display': 'flex', 'flexDirection': 'column'})
            ], className="overall-state-wrapper"),
            
            # Progress bar
            html.Div([
                html.Div([
                    html.Span("Overall Progress", style={'fontWeight': '600'}),
                    html.Span(f"{progress_pct:.1f}%")
                ], className="progress-label-row"),
                html.Div([
                    html.Div(
                        style={'width': f"{progress_pct}%"},
                        className="custom-progress-fill fill-overall"
                    )
                ], className="custom-progress-bg"),
                html.Div(
                    f"{format_size(stats['completed_size'])} of {format_size(stats['total_size'])} transferred" + (f" | Est. Remaining: {format_duration(eta_seconds)}" if eta_seconds is not None else ""),
                    style={'fontSize': '0.7rem', 'color': '#64748b', 'marginTop': '0.25rem', 'textAlign': 'right'}
                )
            ], className="progress-container"),
            
            # Counter Boxes
            html.Div([
                html.Div([
                    html.Span(f"{total_f}", className="stat-value"),
                    html.Span("Total Files", className="stat-label")
                ], className="stat-box"),
                html.Div([
                    html.Span(f"{comp_f}", className="stat-value", style={'color': '#34d399'}),
                    html.Span("Completed", className="stat-label")
                ], className="stat-box"),
                html.Div([
                    html.Span(f"{fail_f}", className="stat-value", style={'color': '#f87171'}),
                    html.Span("Failed", className="stat-label")
                ], className="stat-box"),
                html.Div([
                    html.Span(f"{total_limit}", className="stat-value", style={'color': '#fb923c'}),
                    html.Span("Limit", className="stat-label")
                ], className="stat-box"),
                html.Div([
                    html.Span(f"{pending_f}", className="stat-value", style={'color': '#60a5fa'}),
                    html.Span("Pending", className="stat-label")
                ], className="stat-box")
            ], className="numeric-stats")
        ]

        if not jobs:
            msg = "No jobs have been created for this migration yet."
            return stats_banner_children, html.Div(
                msg,
                style={'gridColumn': '1 / -1', 'textAlign': 'center', 'padding': '3rem', 'color': '#64748b'}
            )

        # Query all semaphores to find which jobs have been halted
        halted_job_ids = set()
        global_halt = False
        conn = db.get_connection(db_path)
        try:
            cursor_sem = conn.execute("SELECT semaphore_name FROM semaphore")
            for row in cursor_sem.fetchall():
                name = row['semaphore_name']
                if name == 'halt':
                    global_halt = True
                elif name.startswith('halt__jobid__'):
                    try:
                        halted_job_ids.add(int(name.split('__')[-1]))
                    except ValueError:
                        pass
        except Exception:
            pass
        finally:
            db.close_connection(conn)
            
        jobs_cards = []
        for j in jobs:
            j_id = j['id']
            j_status = j['status']
            
            job_halt_disabled = j_status in ('completed', 'failed', 'halted') or j_id in halted_job_ids or global_halt
            job_halt_text = "Halted" if (j_status == 'halted' or j_id in halted_job_ids or global_halt) else "Halt"
            job_halt_style = {
                'backgroundColor': '#475569', 
                'border': 'none', 
                'opacity': '0.6', 
                'cursor': 'not-allowed'
            } if job_halt_disabled else {
                'backgroundColor': '#ef4444', 
                'border': 'none'
            }
            j_total_f = j['total_files']
            j_comp_f = j['completed_files']
            j_fail_f = j['failed_files']
            j_pending_f = max(0, j_total_f - (j_comp_f + j_fail_f))
            
            j_progress_pct = (j_comp_f / j_total_f * 100.0) if j_total_f > 0 else 0.0
            
            # Define colors based on status
            # 'created', 'queued', 'spawning', 'transfering', 'halted', 'completed', 'failed'
            j_badge_class = "badge-created"
            if j_status == 'transfering':
                j_badge_class = "badge-transferring"
            elif j_status == 'completed':
                j_badge_class = "badge-completed"
            elif j_status == 'failed':
                j_badge_class = "badge-failed"
            elif j_status == 'queued':
                j_badge_class = "badge-queued"
            elif j_status == 'halted':
                j_badge_class = "badge-halted"
                
            # Speed / ETA Info
            speed_text = None
            if j_status == 'transfering' and j.get('speed') is not None:
                speed_formatted = format_bytes_per_sec(j['speed'])
                eta_formatted = format_duration(j.get('eta_sec')) if j.get('eta_sec') else "Unknown"
                speed_text = f"Speed: {speed_formatted} | ETA: {eta_formatted}"
                
            # Completed duration info if done
            duration_text = None
            if j['completed_at'] and j['started_at']:
                try:
                    # If dates are strings, try calculating or just print completed time
                    duration_text = f"Completed at: {j['completed_at'].split(' ')[-1] if ' ' in j['completed_at'] else j['completed_at']}"
                except Exception:
                    pass
            elif j_status == 'transfering' and j['started_at']:
                duration_text = "Running..."
                
            card = html.Div([
                # Header
                html.Div([
                    html.Span(f"Job #{j_id}", className="job-id-text"),
                    html.Span(j_status, className=f"job-badge {j_badge_class}")
                ], className="job-header"),
                
                # Meta row
                html.Div([
                    html.Span(f"Tries: {j['tries']}"),
                    html.Span(speed_text or duration_text or f"Created: {j['created_at'].split('T')[-1][:8] if 'T' in j['created_at'] else ''}")
                ], className="job-meta-row"),
                
                # Progress
                html.Div([
                    html.Div([
                        html.Span("Progress", style={'fontSize': '0.75rem', 'color': '#94a3b8'}),
                        html.Span(f"{j_progress_pct:.1f}%", style={'fontSize': '0.75rem', 'fontWeight': '600'})
                    ], style={'display': 'flex', 'justifyContent': 'space-between', 'marginBottom': '0.2rem'}),
                    html.Div([
                        html.Div(
                            style={'width': f"{j_progress_pct}%"},
                            className="custom-progress-fill fill-job"
                        )
                    ], className="custom-progress-bg")
                ], className="job-progress-section"),
                
                # Stats grid
                html.Div([
                    html.Div([
                        html.Span(f"{j_total_f}", className="job-stat-val"),
                        html.Span("Files", className="job-stat-lbl")
                    ], className="job-stat-col"),
                    html.Div([
                        html.Span(f"{j_comp_f}", className="job-stat-val", style={'color': '#34d399'}),
                        html.Span("Copied", className="job-stat-lbl")
                    ], className="job-stat-col"),
                    html.Div([
                        html.Span(f"{j_fail_f}", className="job-stat-val", style={'color': '#f87171'}),
                        html.Span("Failed", className="job-stat-lbl")
                    ], className="job-stat-col"),
                    html.Div([
                        html.Span(f"{job_limits[j_id]}", className="job-stat-val", style={'color': '#fb923c'}),
                        html.Span("Limit", className="job-stat-lbl")
                    ], className="job-stat-col"),
                    html.Div([
                        html.Span(f"{j_pending_f}", className="job-stat-val", style={'color': '#60a5fa'}),
                        html.Span("Left", className="job-stat-lbl")
                    ], className="job-stat-col")
                ], className="job-stats-table"),
                
                # Action Buttons
                html.Div([
                    dbc.Button(
                        "Logs...",
                        id={'type': 'view-log-btn', 'index': j_id},
                        color="outline-light",
                        size="sm",
                        className="job-btn",
                        style={'borderColor': 'rgba(255, 255, 255, 0.15)'}
                    ),
                    dbc.Button(
                        "Files...",
                        id={'type': 'view-files-btn', 'index': j_id},
                        color="indigo",
                        size="sm",
                        className="job-btn",
                        style={'borderColor': 'rgba(255, 255, 255, 0.15)'}
                    ),
                    dbc.Button(
                        job_halt_text,
                        id={'type': 'halt-job-btn', 'index': j_id},
                        color="danger",
                        size="sm",
                        className="job-btn",
                        disabled=job_halt_disabled,
                        style=job_halt_style
                    )
                ], className="job-footer-buttons")
                
            ], className="job-card")
            jobs_cards.append(card)
            
        return stats_banner_children, jobs_cards

    # 4. Callback to handle viewing Logs modal
    @app.callback(
        Output('log-modal', 'is_open'),
        Output('log-modal-title', 'children'),
        Output('log-modal-content', 'children'),
        Output('log-modal-job-id-store', 'data'),
        Input({'type': 'view-log-btn', 'index': ALL}, 'n_clicks'),
        Input('close-log-modal', 'n_clicks'),
        Input('close-log-modal-footer', 'n_clicks'),
        Input('refresh-log-btn', 'n_clicks'),
        State('log-modal-job-id-store', 'data'),
        prevent_initial_call=True
    )
    def handle_log_modal(btn_clicks, close_clicks1, close_clicks2, refresh_clicks, stored_job_id):
        ctx = callback_context
        if not ctx.triggered:
            return False, "", "", None
            
        trigger_id = ctx.triggered[0]['prop_id']
        
        # Check if closing
        if 'close-log-modal' in trigger_id:
            return False, "", "", None
            
        # Check if button click or refresh
        job_id = None
        if 'view-log-btn' in trigger_id:
            # Parse dict ID
            import json
            triggered_dict = json.loads(trigger_id.split('.')[0])
            job_id = triggered_dict['index']
            
            # Check if clicked is non-zero
            # Click counts array order maps directly to the matching input query
            # We must verify that the triggered index has actual clicks
            # Simple check: if clicked sum is 0, do not open
            if not any(btn_clicks):
                return False, "", "", None
        elif 'refresh-log-btn' in trigger_id:
            job_id = stored_job_id
            
        if job_id is None:
            return False, "", "", None
            
        # Query job to get log filepath
        conn = db.get_connection(db_path)
        log_filepath = None
        try:
            row = conn.execute("SELECT log_filepath, status FROM job WHERE id = ?", (job_id,)).fetchone()
            if row:
                log_filepath = row['log_filepath']
                job_status = row['status']
        except Exception as e:
            return True, f"Job #{job_id} Log", f"Database error fetching log path: {str(e)}", job_id
        finally:
            db.close_connection(conn)
            
        if not log_filepath:
            return True, f"Job #{job_id} Log", "No log file recorded in database for this job.", job_id
            
        # Get whole log file
        log_content = read_log_file(log_filepath)
        modal_title = f"Log Viewer \u2014 Job #{job_id} ({job_status})"
        
        return True, modal_title, log_content, job_id

    # 5. Callback to handle viewing Files details modal
    # 5a. Callback to track currently viewed job ID
    @app.callback(
        Output('files-modal-job-id-store', 'data'),
        Input({'type': 'view-files-btn', 'index': ALL}, 'n_clicks'),
        Input('close-files-modal', 'n_clicks'),
        Input('close-files-modal-footer', 'n_clicks'),
        prevent_initial_call=True
    )
    def update_job_id_store(btn_clicks, close_clicks1, close_clicks2):
        ctx = callback_context
        if not ctx.triggered:
            return None
            
        trigger_id = ctx.triggered[0]['prop_id']
        
        if 'close-files-modal' in trigger_id:
            return None
            
        if 'view-files-btn' in trigger_id:
            import json
            triggered_dict = json.loads(trigger_id.split('.')[0])
            job_id = triggered_dict['index']
            if any(btn_clicks):
                return job_id
                
        return None

    # 5b. Callback to manage column sorting state
    @app.callback(
        Output('files-modal-sort-store', 'data'),
        Input({'type': 'files-col-header', 'index': ALL}, 'n_clicks'),
        Input({'type': 'view-files-btn', 'index': ALL}, 'n_clicks'),
        State('files-modal-sort-store', 'data'),
        prevent_initial_call=True
    )
    def update_sort_state(header_clicks, btn_clicks, current_sort):
        ctx = callback_context
        if not ctx.triggered:
            return current_sort
            
        trigger_id = ctx.triggered[0]['prop_id']
        
        if 'view-files-btn' in trigger_id:
            # Reset sort store to default (percent complete descending) when opening a job's files list
            return {'col': 'pct_complete', 'asc': False}
            
        if 'files-col-header' in trigger_id:
            # If the callback was triggered by element rendering/mounting rather than a real click, preserve sort
            if not header_clicks or all(c is None or c == 0 for c in header_clicks):
                return current_sort
                
            import json
            triggered_dict = json.loads(trigger_id.split('.')[0])
            col_clicked = triggered_dict['index']
            
            if current_sort and current_sort.get('col') == col_clicked:
                return {'col': col_clicked, 'asc': not current_sort.get('asc', True)}
            else:
                # Default sort for percent complete descending, for others ascending
                default_asc = col_clicked != 'pct_complete'
                return {'col': col_clicked, 'asc': default_asc}
                
        return current_sort

    # 5c. Render the file details modal dynamically based on job ID and sorting settings
    @app.callback(
        Output('files-modal', 'is_open'),
        Output('files-modal-title', 'children'),
        Output('files-modal-content', 'children'),
        Input('files-modal-job-id-store', 'data'),
        Input('files-modal-sort-store', 'data'),
        prevent_initial_call=True
    )
    def render_files_modal(job_id, sort_data):
        if job_id is None:
            return False, "", ""
            
        # Fetch file list
        files = get_job_file_details(db_path, job_id)
        if not files:
            return True, f"Job #{job_id} File Details", html.Div("No files mapped to this job in database.", style={'color': '#94a3b8'}),
            
        # Get log path and parse chunk lengths from copy.log
        conn = db.get_connection(db_path)
        log_filepath = None
        try:
            row = conn.execute("SELECT log_filepath FROM job WHERE id = ?", (job_id,)).fetchone()
            if row:
                log_filepath = row['log_filepath']
        except Exception:
            pass
        finally:
            db.close_connection(conn)
            
        chunk_sums = get_chunk_sums(log_filepath)
        
        # Process files list with calculated fields
        processed_files = []
        for f in files:
            status = f['status']
            total_size = f['size_bytes_source']
            
            # Calculate % Complete
            if status == 'completed':
                pct_complete = 100.0
            else:
                if total_size is None or total_size <= 0:
                    pct_complete = 0.0
                else:
                    filepath = f['source_filepath']
                    uploaded_bytes = chunk_sums.get(filepath, 0)
                    pct_complete = min(100.0, (uploaded_bytes / total_size) * 100.0)
                    
            processed_files.append({
                'source_filepath': f['source_filepath'],
                'destination_filepath': f['destination_filepath'] or "",
                'size_bytes_source': total_size or 0,
                'tries': f['tries'] or 0,
                'status': status,
                'pct_complete': pct_complete,
                'completed_at': f['completed_at'],
                'failed_reason': f['failed_reason']
            })
            
        # Sort processed_files based on sort_data
        if sort_data:
            sort_col = sort_data.get('col', 'pct_complete')
            sort_asc = sort_data.get('asc', False)
            processed_files = sort_files(processed_files, sort_col, sort_asc)
                
        # Helper to render sorting indicators (up/down triangles)
        def get_header_label(col_id, display_name):
            if sort_data and sort_data.get('col') == col_id:
                indicator = " \u25b2" if sort_data.get('asc') else " \u25bc"
            else:
                indicator = ""
            return html.Span([
                display_name,
                html.Span(indicator, style={'color': '#818cf8', 'fontWeight': 'bold'})
            ])
            
        # Render table
        table_header = [
            html.Tr([
                html.Th(get_header_label('destination_filepath', "Destination File Path"),
                        id={'type': 'files-col-header', 'index': 'destination_filepath'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_header_label('size_bytes_source', "Size"),
                        id={'type': 'files-col-header', 'index': 'size_bytes_source'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_header_label('tries', "Tries"),
                        id={'type': 'files-col-header', 'index': 'tries'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_header_label('status', "Status"),
                        id={'type': 'files-col-header', 'index': 'status'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_header_label('pct_complete', "% Complete"),
                        id={'type': 'files-col-header', 'index': 'pct_complete'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th("Details")
            ])
        ]
        
        table_rows = []
        for f in processed_files:
            # Badges for file status
            status = f['status']
            status_badge_class = "badge-created"
            if status == 'completed':
                status_badge_class = "badge-completed"
            elif status == 'failed':
                status_badge_class = "badge-failed"
            elif status == 'started':
                status_badge_class = "badge-transferring"
            elif status == 'transfering':
                status_badge_class = "badge-transferring"
                
            badge = html.Span(status, className=f"job-badge {status_badge_class}")
            
            detail_val = ""
            if status == 'failed' and f['failed_reason']:
                detail_val = f['failed_reason']
            elif status == 'completed' and f['completed_at']:
                detail_val = f"Done: {f['completed_at']}"
                
            table_rows.append(html.Tr([
                html.Td(f['destination_filepath'], style={'wordBreak': 'break-all', 'maxWidth': '350px'}),
                html.Td(format_size(f['size_bytes_source'])),
                html.Td(str(f['tries'])),
                html.Td(badge),
                html.Td(f"{f['pct_complete']:.1f}%"),
                html.Td(detail_val, style={'fontSize': '0.75rem', 'color': '#ef4444' if status == 'failed' else '#94a3b8', 'maxWidth': '250px', 'wordBreak': 'break-word'})
            ]))
            
        table_body = [html.Tbody(table_rows)]
        
        file_table = dbc.Table(
            table_header + table_body,
            bordered=True,
            hover=True,
            responsive=True,
            className="custom-table"
        )
        
        modal_title = f"File Transfers Details \u2014 Job #{job_id} ({len(files)} total files)"
        return True, modal_title, file_table

    # 6. Callback to toggle histogram collapsible panel
    @app.callback(
        Output('histogram-collapse', 'is_open'),
        Output('collapse-chevron', 'children'),
        Input('histogram-collapse-toggle', 'n_clicks'),
        State('histogram-collapse', 'is_open'),
        prevent_initial_call=True
    )
    def toggle_histogram_collapse(n_clicks, is_open):
        if is_open:
            return False, "\u25bc"
        return True, "\u25b2"

    # 7. Callback to update job size distribution histogram
    @app.callback(
        Output('job-distribution-histogram', 'figure'),
        Input('migration-picker', 'value'),
        Input('histogram-dimension', 'value'),
        Input('refresh-interval', 'n_intervals'),
        Input('force-refresh-btn', 'n_clicks'),
        Input('histogram-collapse', 'is_open')
    )
    def update_histogram(migration_id, dimension, n_intervals, n_clicks, is_open):
        import plotly.graph_objects as go
        if not is_open:
            return go.Figure()
            
        if migration_id is None:
            return go.Figure()
            
        data = get_job_distribution_data(db_path, migration_id)
        if not data:
            fig = go.Figure()
            fig.update_layout(
                paper_bgcolor='rgba(0,0,0,0)',
                plot_bgcolor='rgba(0,0,0,0)',
                xaxis={'visible': False},
                yaxis={'visible': False},
                annotations=[{
                    'text': 'No job data available for distribution',
                    'xref': 'paper',
                    'yref': 'paper',
                    'showarrow': False,
                    'font': {'size': 14, 'color': '#64748b'}
                }]
            )
            return fig
            
        if dimension == 'bytes':
            values = [d['total_bytes'] for d in data]
            x_title = "Job Size (Bytes)"
            color = '#8b5cf6'  # Purple-ish
            hovertemplate = "<b>Range:</b> %{x}<br><b>Count:</b> %{y}<extra></extra>"
        else:
            values = [d['total_files'] for d in data]
            x_title = "Files per Job"
            color = '#6366f1'  # Indigo
            hovertemplate = "<b>Range:</b> %{x}<br><b>Count:</b> %{y}<extra></extra>"
            
        fig = go.Figure(data=[go.Histogram(
            x=values,
            nbinsx=10,
            marker_color=color,
            marker_line_width=1.5,
            marker_line_color='rgba(255, 255, 255, 0.15)',
            hovertemplate=hovertemplate,
            opacity=0.85
        )])
        
        fig.update_layout(
            margin={'l': 40, 'r': 20, 't': 15, 'b': 40},
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            xaxis={
                'title': {
                    'text': x_title,
                    'font': {'color': '#94a3b8', 'size': 11}
                },
                'tickfont': {'color': '#64748b', 'size': 10},
                'gridcolor': 'rgba(255, 255, 255, 0.05)',
                'zeroline': False
            },
            yaxis={
                'title': {
                    'text': "Number of Jobs",
                    'font': {'color': '#94a3b8', 'size': 11}
                },
                'tickfont': {'color': '#64748b', 'size': 10},
                'gridcolor': 'rgba(255, 255, 255, 0.05)',
                'zeroline': False,
                'dtick': 1
            },
            hoverlabel={
                'bgcolor': '#0f172a',
                'bordercolor': 'rgba(255, 255, 255, 0.15)',
                'font': {'color': '#f8fafc'}
            },
            bargap=0.08
        )
        
        if dimension == 'bytes':
            fig.update_layout(xaxis={'tickformat': '.3s'})
            
        return fig

    # 8. Callback to handle Halt button click and update its status
    @app.callback(
        Output('halt-btn', 'disabled'),
        Output('halt-btn', 'children'),
        Output('halt-btn', 'style'),
        Input('halt-btn', 'n_clicks'),
        Input('refresh-interval', 'n_intervals'),
        Input('force-refresh-btn', 'n_clicks'),
        State('migration-picker', 'value'),
        State('halt-btn', 'disabled')
    )
    def handle_halt_click(n_clicks, n_intervals, force_clicks, migration_id, currently_disabled):
        ctx = callback_context
        triggered_id = ctx.triggered[0]['prop_id'] if ctx.triggered else None
        
        # If clicked and not already disabled, insert the halt semaphore
        if triggered_id == 'halt-btn.n_clicks' and n_clicks and not currently_disabled:
            conn = db.get_connection(db_path)
            try:
                db.insert_semaphore(conn, "halt")
            except Exception as e:
                print(f"Error inserting halt semaphore: {e}", file=sys.stderr)
            finally:
                db.close_connection(conn)
                
        # Check if halt semaphore exists in database to disable the button
        conn = db.get_connection(db_path)
        is_halted = False
        try:
            is_halted = db.check_semaphore(conn, ["halt"])
        except Exception:
            pass
        finally:
            db.close_connection(conn)
            
        # Check if the status of all jobs is 'created'
        all_created = False
        if migration_id is not None:
            conn = db.get_connection(db_path)
            try:
                cursor = conn.execute("SELECT status FROM job WHERE migration_id = ?", (migration_id,))
                statuses = [row['status'] for row in cursor.fetchall()]
                if statuses and all(status == 'created' for status in statuses):
                    all_created = True
            except Exception:
                pass
            finally:
                db.close_connection(conn)

        if is_halted:
            return True, "Halted", {
                'backgroundColor': '#475569',
                'border': 'none',
                'borderRadius': '8px',
                'padding': '0.55rem 1.25rem',
                'fontWeight': '600',
                'marginTop': '0.1rem',
                'cursor': 'not-allowed',
                'opacity': '0.6'
            }
        elif all_created:
            return True, "Halt", {
                'backgroundColor': '#475569',
                'border': 'none',
                'borderRadius': '8px',
                'padding': '0.55rem 1.25rem',
                'fontWeight': '600',
                'marginTop': '0.1rem',
                'cursor': 'not-allowed',
                'opacity': '0.6'
            }
        else:
            return False, "Halt", {
                'backgroundColor': '#ef4444',
                'border': 'none',
                'borderRadius': '8px',
                'padding': '0.55rem 1.25rem',
                'fontWeight': '600',
                'marginTop': '0.1rem'
            }

    # 9. Callback to handle job-specific Halt button clicks
    @app.callback(
        Output({'type': 'halt-job-btn', 'index': MATCH}, 'disabled'),
        Output({'type': 'halt-job-btn', 'index': MATCH}, 'children'),
        Output({'type': 'halt-job-btn', 'index': MATCH}, 'style'),
        Input({'type': 'halt-job-btn', 'index': MATCH}, 'n_clicks'),
        State({'type': 'halt-job-btn', 'index': MATCH}, 'id'),
        State({'type': 'halt-job-btn', 'index': MATCH}, 'disabled'),
        prevent_initial_call=True
    )
    def handle_job_halt_click(n_clicks, button_id, currently_disabled):
        if n_clicks and not currently_disabled:
            job_id = button_id['index']
            conn = db.get_connection(db_path)
            try:
                db.insert_semaphore(conn, f"halt__jobid__{job_id}")
            except Exception as e:
                print(f"Error inserting job-specific halt semaphore: {e}", file=sys.stderr)
            finally:
                db.close_connection(conn)
                
        return True, "Halted", {
            'backgroundColor': '#475569',
            'border': 'none',
            'opacity': '0.6',
            'cursor': 'not-allowed'
        }

    # 10. Callback to handle column sorting state for active transfers
    @app.callback(
        Output('active-transfers-sort-store', 'data'),
        Input({'type': 'transfers-col-header', 'index': ALL}, 'n_clicks'),
        State('active-transfers-sort-store', 'data'),
        prevent_initial_call=True
    )
    def update_transfers_sort_state(header_clicks, current_sort):
        ctx = callback_context
        if not ctx.triggered:
            return current_sort
            
        trigger_id = ctx.triggered[0]['prop_id']
        
        if 'transfers-col-header' in trigger_id:
            # If the callback was triggered by element rendering/mounting rather than a real click, preserve sort
            if not header_clicks or all(c is None or c == 0 for c in header_clicks):
                return current_sort
                
            import json
            triggered_dict = json.loads(trigger_id.split('.')[0])
            col_clicked = triggered_dict['index']
            
            if current_sort and current_sort.get('col') == col_clicked:
                return {'col': col_clicked, 'asc': not current_sort.get('asc', True)}
            else:
                default_asc = col_clicked not in ('pct_complete', 'transferred', 'size')
                return {'col': col_clicked, 'asc': default_asc}
                
        return current_sort

    # 11. Callback to render and update active transfers list dynamically
    @app.callback(
        Output('transfers-collapse', 'is_open'),
        Output('transfers-collapse-chevron', 'children'),
        Output('active-transfers-table-container', 'children'),
        Input('transfers-collapse-toggle', 'n_clicks'),
        Input('active-transfers-sort-store', 'data'),
        Input('refresh-interval', 'n_intervals'),
        Input('force-refresh-btn', 'n_clicks'),
        State('migration-picker', 'value'),
        State('transfers-collapse', 'is_open'),
        prevent_initial_call=False
    )
    def update_active_transfers(n_clicks_toggle, sort_data, n_intervals, force_clicks, migration_id, is_open):
        ctx = callback_context
        triggered_id = ctx.triggered[0]['prop_id'] if ctx.triggered else None
        
        if triggered_id == 'transfers-collapse-toggle.n_clicks':
            is_open = not is_open
            
        chevron = "\u25b2" if is_open else "\u25bc"
        
        if not is_open:
            return is_open, chevron, html.Div("Expand to view active transfers.", style={'color': '#64748b'})
            
        if migration_id is None:
            return is_open, chevron, html.Div("No migration selected.", style={'color': '#94a3b8'})
            
        # Get active transferring files
        conn = db.get_connection(db_path)
        active_files = []
        try:
            cursor = conn.execute(
                """
                SELECT jf.job_id, jf.source_filepath, jf.status, f.size_bytes_source, jf.tries, j.log_filepath
                FROM job_file jf
                JOIN file f ON jf.file_id = f.id
                JOIN job j ON jf.job_id = j.id
                WHERE j.migration_id = ? AND jf.status != 'completed'
                """,
                (migration_id,)
            )
            active_files = [dict(r) for r in cursor.fetchall()]
        except Exception:
            pass
        finally:
            db.close_connection(conn)
            
        if not active_files:
            return is_open, chevron, html.Div("No files currently transferring.", style={'color': '#94a3b8', 'textAlign': 'center', 'padding': '1.5rem'})
            
        # Group by log file and scan
        log_paths = set(f['log_filepath'] for f in active_files if f['log_filepath'])
        all_logs_transfers = {}
        for lp in log_paths:
            all_logs_transfers[lp] = get_active_transfers_from_log(lp)
            
        active_rows = []
        for af in active_files:
            lp = af['log_filepath']
            filepath = af['source_filepath']
            
            job_transfers = all_logs_transfers.get(lp, {})
            file_transfer = job_transfers.get(filepath)
            
            if file_transfer:
                total_size = af['size_bytes_source'] or 0
                transferred = file_transfer['transferred_bytes']
                
                # Skip files that are completed transferring
                if total_size > 0 and transferred >= total_size:
                    continue
                    
                pct = min(100.0, (transferred / total_size * 100.0)) if total_size > 0 else 0.0
                
                dt_first = file_transfer['first_time']
                from datetime import datetime
                now = datetime.now()
                elapsed = (now - dt_first).total_seconds()
                if elapsed <= 0:
                    elapsed = 1.0
                    
                remaining = max(0, total_size - transferred)
                
                if transferred > 0:
                    speed = transferred / elapsed
                    eta_sec = remaining / speed if speed > 0 else None
                else:
                    eta_sec = None
                    
                active_rows.append({
                    'job_id': af['job_id'],
                    'source_filepath': filepath,
                    'file_name': os.path.basename(filepath),
                    'started': file_transfer['start_str'],
                    'size': total_size,
                    'transferred': transferred,
                    'pct_complete': pct,
                    'eta': eta_sec
                })
                
        if not active_rows:
            return is_open, chevron, html.Div("No files currently transferring.", style={'color': '#94a3b8', 'textAlign': 'center', 'padding': '1.5rem'})
            
        # Sort active_rows based on sort_data (default to pct_complete descending)
        sort_col = 'pct_complete'
        sort_asc = False
        if sort_data and isinstance(sort_data, dict):
            sort_col = sort_data.get('col', 'pct_complete')
            sort_asc = sort_data.get('asc', False)
            
        if sort_col in ('file_name', 'started'):
            active_rows.sort(key=lambda x: str(x.get(sort_col, '')).lower(), reverse=not sort_asc)
        elif sort_col == 'eta':
            active_rows.sort(key=lambda x: (x.get(sort_col) is None, x.get(sort_col) or 0), reverse=not sort_asc)
        else:
            active_rows.sort(key=lambda x: x.get(sort_col, 0), reverse=not sort_asc)
                
        # Helper to render sorting indicators
        def get_transfers_header_label(col_id, display_name):
            if sort_data and sort_data.get('col') == col_id:
                indicator = " \u25b2" if sort_data.get('asc') else " \u25bc"
            else:
                indicator = ""
            return html.Span([
                display_name,
                html.Span(indicator, style={'color': '#818cf8', 'fontWeight': 'bold'})
            ])
            
        table_header = [
            html.Tr([
                html.Th(get_transfers_header_label('job_id', "Job Id"),
                        id={'type': 'transfers-col-header', 'index': 'job_id'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('file_name', "File"),
                        id={'type': 'transfers-col-header', 'index': 'file_name'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('started', "Started"),
                        id={'type': 'transfers-col-header', 'index': 'started'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('size', "Size"),
                        id={'type': 'transfers-col-header', 'index': 'size'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('transferred', "Transferred"),
                        id={'type': 'transfers-col-header', 'index': 'transferred'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('pct_complete', "% Complete"),
                        id={'type': 'transfers-col-header', 'index': 'pct_complete'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'}),
                html.Th(get_transfers_header_label('eta', "ETA"),
                        id={'type': 'transfers-col-header', 'index': 'eta'},
                        n_clicks=0,
                        style={'cursor': 'pointer', 'userSelect': 'none'})
            ])
        ]
        
        table_rows = []
        for r in active_rows:
            eta_display = format_duration(r['eta']) if r['eta'] is not None else "Calculating..."
            
            table_rows.append(html.Tr([
                html.Td(str(r['job_id'])),
                html.Td(r['file_name'], style={'wordBreak': 'break-all', 'maxWidth': '350px'}),
                html.Td(r['started']),
                html.Td(format_size(r['size'])),
                html.Td(format_size(r['transferred'])),
                html.Td(f"{r['pct_complete']:.1f}%"),
                html.Td(eta_display)
            ]))
            
        table_body = [html.Tbody(table_rows)]
        
        table = dbc.Table(
            table_header + table_body,
            bordered=True,
            hover=True,
            responsive=True,
            className="custom-table"
        )
        return is_open, chevron, table

    # clientside callback to scroll the log area to the bottom when open or refreshed
    app.clientside_callback(
        """
        function(log_content, is_open) {
            if (is_open && log_content) {
                setTimeout(function() {
                    var el = document.getElementById('log-modal-content');
                    if (el) {
                        el.scrollTop = el.scrollHeight;
                    }
                }, 80);
            }
            return window.dash_clientside.no_update;
        }
        """,
        Output('log-modal-content', 'id'),
        Input('log-modal-content', 'children'),
        Input('log-modal', 'is_open'),
        prevent_initial_call=True
    )

    # Run the server
    app.run(debug=False, port=port, host=host)

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--db-path", default=const.DB_FILE)
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()
    handle_dashboard(args)
