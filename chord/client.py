"""Client library: one lookup, then one call to the owner. No retries yet."""

from chord.core.constants import CLIENT_TIMEOUT
from chord.core.ids import chord_hash
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError, call


class Client:
    def __init__(self, bootstraps: list[tuple[str, int]]):
        self.bootstraps = bootstraps

    def _ask_bootstrap(self, request: dict) -> dict:
        last: Exception | None = None
        for host, port in self.bootstraps:  # the first one that answers
            try:
                return call(host, port, request, CLIENT_TIMEOUT)
            except CallFailed as exc:
                last = exc
        raise CallFailed(f"no bootstrap answered: {last}")

    def lookup(self, key: str) -> tuple[list[NodeRef], list[int]]:
        reply = self._ask_bootstrap({"op": "FIND_SUCCESSOR", "id": chord_hash(key)})
        return [NodeRef.from_json(n) for n in reply["successors"]], reply["path"]

    def _at_owner(self, key: str, request: dict) -> dict:
        owner = self.lookup(key)[0][0]
        return call(owner.host, owner.port, request, CLIENT_TIMEOUT)

    def put(self, key: str, value) -> dict:
        return self._at_owner(key, {"op": "PUT", "key": key, "value": value})

    def add(self, key: str, member) -> dict:
        return self._at_owner(key, {"op": "ADD", "key": key, "member": member})

    def get(self, key: str) -> dict:
        """Asks the owner only."""
        return self._at_owner(key, {"op": "GET", "key": key})

    def state(self, host: str, port: int, keys: bool = False) -> dict:
        return call(host, port, {"op": "STATE", "keys": keys}, CLIENT_TIMEOUT)
