"""Protocol constants"""

PROTOCOL_VERSION = 1

# Identifier space
M = 8
RING_SIZE = 2 ** M

# Default address
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 7400

# Ring and replication sizes
SUCCESSOR_LIST_LEN = 3
REPLICATION_FACTOR = 3

# Periodic tasks, in seconds
STABILIZE_INTERVAL = 1.0
CHECK_PRED_INTERVAL = 1.0
FIX_FINGER_INTERVAL = 0.5
REPLICATE_INTERVAL = 5.0

# Timeouts in seconds, and client attempts
RPC_TIMEOUT = 0.5
CLIENT_TIMEOUT = 5.0
CLIENT_RETRIES = 5

# Lookup limits
LOOKUP_CANDIDATES = 3
MAX_LOOKUP_RPCS = 32

# Message limits
MAX_LINE_BYTES = 1048576
MAX_VALUE_BYTES = 65536
REPLICATE_BATCH = 128

# Retryable error codes and backoff schedule
RETRYABLE = {"NOT_RESPONSIBLE", "UNAVAILABLE"}
BACKOFF = (0.5, 1, 2, 2, 2)
