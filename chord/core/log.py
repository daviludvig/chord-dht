"""HH:MM:SS.mmm n<id> <EVENT> <details>"""

import threading
from datetime import datetime

_lock = threading.Lock()


def log(node_id: int, event: str, details: str = "") -> None:
    now = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    line = f"{now} n{node_id} {event} {details}".rstrip()
    with _lock:
        print(line, flush=True)
