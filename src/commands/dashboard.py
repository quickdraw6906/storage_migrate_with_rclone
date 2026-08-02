import os
import sys
import sqlite3
import time
from typing import List, Dict, Any, Optional

import dash
from dash import html, dcc, Input, Output, State, MATCH, ALL, callback_context
import dash_bootstrap_components as dbc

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

def tail_log_file(filepath: str, max_lines: int = 150) -> str:
    if not filepath or not os.path.exists(filepath):
        return f"Log file not found at local path:\\n{filepath}\\n\\nNote: If this was run in another directory, ensure the log folder matches."
    try:
        with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
            lines = f.readlines()
            if len(lines) > max_lines:
                return "".join(lines[-max_lines:])
            return "".join(lines)
    except Exception as e:
        return f"Error reading log file: {str(e)}"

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
        # File counters aggregated from file table with job_file status joins
        row_files = conn.execute(
            """
            SELECT 
                COUNT(id) as total_files,
                SUM(size_bytes_source) as total_size,
                SUM(CASE WHEN file_state = 3 THEN 1 ELSE 0 END) as completed_files,
                SUM(CASE WHEN file_state = 3 THEN size_bytes_source ELSE 0 END) as completed_size,
                SUM(CASE WHEN file_state = 2 THEN 1 ELSE 0 END) as failed_files,
                SUM(CASE WHEN file_state = 2 THEN size_bytes_source ELSE 0 END) as failed_size
            FROM (
                SELECT 
                    f.id,
                    f.size_bytes_source,
                    MAX(CASE WHEN jf.status = 'completed' THEN 3
                             WHEN jf.status = 'failed' THEN 2
                             WHEN jf.status IS NOT NULL THEN 1
                             ELSE 0 END) as file_state
                FROM file f
                LEFT JOIN job_file jf ON f.id = jf.file_id
                WHERE f.migration_id = ?
                GROUP BY f.id
            )
            """,
            (migration_id,)
        ).fetchone()
        
        total_files = row_files['total_files'] or 0
        total_size = row_files['total_size'] or 0
        completed_files = row_files['completed_files'] or 0
        completed_size = row_files['completed_size'] or 0
        failed_files = row_files['failed_files'] or 0
        failed_size = row_files['failed_size'] or 0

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
                                    {'label': 'Every 2s', 'value': 2000},
                                    {'label': 'Every 5s', 'value': 5000},
                                    {'label': 'Every 15s', 'value': 15000},
                                    {'label': 'Every 30s', 'value': 30000}
                                ],
                                value=5000,
                                clearable=False,
                                searchable=False,
                                className="dash-dropdown"
                            )
                        ], className="control-item"),
                        
                        # Toggle Switch for Halted Jobs
                        html.Div([
                            html.Label("\u00a0", className="control-label"),
                            dbc.Checklist(
                                id='show-halted-toggle',
                                options=[{'label': 'Show halted jobs', 'value': 'show'}],
                                value=[],
                                switch=True,
                                style={'marginTop': '0.45rem', 'color': '#94a3b8', 'fontWeight': '500'}
                            )
                        ], className="control-item"),
                        
                        # Force Refresh Button
                        html.Div([
                            html.Label("\u00a0", className="control-label"),
                            dbc.Button(
                                "Refresh Now",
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
                        ], className="control-item")
                    ], className="controls-container")
                ], className="title-container"),
                
                # Overall Stats Row
                html.Div(id='overall-stats-banner', className="stats-banner")
            ], className="glass-header"),
            
            # Jobs Grid Section
            html.Div(id='jobs-grid-container', className="jobs-grid"),
            
            # Background update interval
            dcc.Interval(
                id='refresh-interval',
                interval=5000,
                n_intervals=0
            ),
            
            # Invisible storage to keep track of selected migration ID
            dcc.Store(id='selected-migration-store'),
            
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
                    dbc.Button("Force Refresh", id="refresh-log-btn", color="primary", size="sm", className="mr-auto"),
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
                    html.Div(id="files-modal-content", style={'maxHeight': '500px', 'overflowY': 'auto'})
                ]),
                dbc.ModalFooter([
                    dbc.Button("Close", id="close-files-modal-footer", color="secondary", size="sm")
                ])
            ], id="files-modal", size="xl", is_open=False)
            
        ], className="dashboard-container")
    ])
    
    # ------------------ CALLBACKS ------------------
    
    # 1. Update the migrations picker options list
    @app.callback(
        Output('migration-picker', 'options'),
        Output('migration-picker', 'value'),
        Input('refresh-interval', 'n_intervals'),
        State('migration-picker', 'value')
    )
    def populate_migrations(n_intervals, current_value):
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

    # 2. Control interval rate
    @app.callback(
        Output('refresh-interval', 'interval'),
        Output('refresh-interval', 'disabled'),
        Input('refresh-interval-selector', 'value')
    )
    def set_interval_rate(value):
        if value == 0:
            return 5000, True  # Disabled (doesn't fire), but default internal set to 5s
        return value, False

    # 3. Handle page updates (Stats banner and jobs cards grid)
    @app.callback(
        Output('overall-stats-banner', 'children'),
        Output('jobs-grid-container', 'children'),
        Input('migration-picker', 'value'),
        Input('refresh-interval', 'n_intervals'),
        Input('force-refresh-btn', 'n_clicks'),
        Input('show-halted-toggle', 'value')
    )
    def update_dashboard_data(migration_id, n_intervals, n_clicks, show_halted):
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
        
        # Calculate overall transfer percentage
        total_f = stats['total_files']
        comp_f = stats['completed_files']
        fail_f = stats['failed_files']
        pending_f = max(0, total_f - (comp_f + fail_f))
        
        progress_pct = (comp_f / total_f * 100.0) if total_f > 0 else 0.0
        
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
                    f"{format_size(stats['completed_size'])} of {format_size(stats['total_size'])} transferred",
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
                    html.Span(f"{pending_f}", className="stat-value", style={'color': '#60a5fa'}),
                    html.Span("Pending", className="stat-label")
                ], className="stat-box")
            ], className="numeric-stats")
        ]
        
        # Get Job Cards Details
        jobs = get_jobs_list(db_path, migration_id)
        if not show_halted or 'show' not in show_halted:
            jobs = [j for j in jobs if j['status'] != 'halted']

        if not jobs:
            msg = "No jobs have been created for this migration yet." if not get_jobs_list(db_path, migration_id) else "No active or non-halted jobs found."
            return stats_banner_children, html.Div(
                msg,
                style={'gridColumn': '1 / -1', 'textAlign': 'center', 'padding': '3rem', 'color': '#64748b'}
            )
            
        jobs_cards = []
        for j in jobs:
            j_id = j['id']
            j_status = j['status']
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
                        html.Span(f"{j_pending_f}", className="job-stat-val", style={'color': '#60a5fa'}),
                        html.Span("Left", className="job-stat-lbl")
                    ], className="job-stat-col")
                ], className="job-stats-table"),
                
                # Action Buttons
                html.Div([
                    dbc.Button(
                        "View Logs",
                        id={'type': 'view-log-btn', 'index': j_id},
                        color="outline-light",
                        size="sm",
                        className="job-btn",
                        style={'borderColor': 'rgba(255, 255, 255, 0.15)'}
                    ),
                    dbc.Button(
                        "View Files",
                        id={'type': 'view-files-btn', 'index': j_id},
                        color="indigo",
                        size="sm",
                        className="job-btn",
                        style={'backgroundColor': '#6366f1', 'border': 'none'}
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
            
        # Get tail of log file
        log_tail = tail_log_file(log_filepath)
        modal_title = f"Live Log Tail \u2014 Job #{job_id} ({job_status})"
        
        return True, modal_title, log_tail, job_id

    # 5. Callback to handle viewing Files details modal
    @app.callback(
        Output('files-modal', 'is_open'),
        Output('files-modal-title', 'children'),
        Output('files-modal-content', 'children'),
        Input({'type': 'view-files-btn', 'index': ALL}, 'n_clicks'),
        Input('close-files-modal', 'n_clicks'),
        Input('close-files-modal-footer', 'n_clicks'),
        prevent_initial_call=True
    )
    def handle_files_modal(btn_clicks, close_clicks1, close_clicks2):
        ctx = callback_context
        if not ctx.triggered:
            return False, "", ""
            
        trigger_id = ctx.triggered[0]['prop_id']
        
        # Check if closing
        if 'close-files-modal' in trigger_id:
            return False, "", ""
            
        # Parse job ID
        job_id = None
        if 'view-files-btn' in trigger_id:
            import json
            triggered_dict = json.loads(trigger_id.split('.')[0])
            job_id = triggered_dict['index']
            if not any(btn_clicks):
                return False, "", ""
                
        if job_id is None:
            return False, "", ""
            
        # Fetch file list
        files = get_job_file_details(db_path, job_id)
        if not files:
            return True, f"Job #{job_id} File Details", html.Div("No files mapped to this job in database.", style={'color': '#94a3b8'}),
            
        # Render table
        table_header = [
            html.Tr([
                html.Th("Source File Path"),
                html.Th("Destination File Path"),
                html.Th("Size"),
                html.Th("Tries"),
                html.Th("Status"),
                html.Th("Details")
            ])
        ]
        
        table_rows = []
        for f in files:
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
                html.Td(f['source_filepath'], style={'wordBreak': 'break-all', 'maxWidth': '350px'}),
                html.Td(f['destination_filepath'] or "", style={'wordBreak': 'break-all', 'maxWidth': '350px'}),
                html.Td(format_size(f['size_bytes_source'])),
                html.Td(str(f['tries'])),
                html.Td(badge),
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
