def normalize_remote(remote: str) -> str:
    """
    Normalizes rclone remote paths by stripping trailing colons and slashes.
    e.g., 'dropbox:' -> 'dropbox', 'dropbox:/subfolder/' -> 'dropbox:/subfolder'
    """
    if not remote:
        return ""
    remote = remote.strip()
    while remote.endswith("/") or remote.endswith(":"):
        remote = remote[:-1]
    return remote

def get_rclone_command_path(remote: str) -> str:
    """
    Converts a normalized remote path into a valid rclone command path.
    e.g., 'dropbox' -> 'dropbox:/', 'dropbox:subfolder' -> 'dropbox:subfolder/'
    """
    if ":" in remote:
        return f"{remote}/"
    return f"{remote}:/"

def print_row_table(row, title: str = None, max_val_width: int = 100, untruncated_keys=("failed_reason", "rclone_command")):
    """
    Prints a sqlite3.Row or dict record in an aligned fixed-width table format.
    Fields specified in untruncated_keys will not be truncated.
    """
    if not row:
        return
    row_dict = dict(row)
    items = []
    untruncated_set = set(untruncated_keys) if untruncated_keys else set()
    
    for k, v in row_dict.items():
        v_str = str(v).replace('\n', '\\n') if v is not None else 'None'
        items.append((k, v_str))
    
    key_len = max([len(k) for k, _ in items] + [5])
    
    val_lengths = []
    for k, v in items:
        if k in untruncated_set:
            val_lengths.append(len(v))
        else:
            val_lengths.append(min(len(v), max_val_width))
    val_len = max(val_lengths + [5])
    
    border = f"+{'-' * (key_len + 2)}+{'-' * (val_len + 2)}+"
    
    lines = []
    if title:
        lines.append(f"{title}:")
    lines.append(border)
    lines.append(f"| {'Field'.ljust(key_len)} | {'Value'.ljust(val_len)} |")
    lines.append(border)
    for k, v in items:
        if k not in untruncated_set and len(v) > val_len:
            v_disp = v[:val_len - 3] + "..."
        else:
            v_disp = v
        lines.append(f"| {k.ljust(key_len)} | {v_disp.ljust(val_len)} |")
    lines.append(border)
    
    print("\n".join(lines))
