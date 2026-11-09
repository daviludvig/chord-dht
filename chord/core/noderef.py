"""NodeRef: the address of a node, identified by its id alone."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class NodeRef:
    id: int
    host: str = field(compare=False)
    port: int = field(compare=False)

    def to_json(self) -> dict:
        return {"id": self.id, "host": self.host, "port": self.port}

    @staticmethod
    def from_json(d: dict) -> "NodeRef":
        if not isinstance(d, dict):
            raise ValueError("NodeRef must be an object")
        id_, host, port = d.get("id"), d.get("host"), d.get("port")
        if (type(id_) is not int or not isinstance(host, str)
                or type(port) is not int):
            raise ValueError(f"malformed NodeRef: {d!r}")
        return NodeRef(id_, host, port)

    def __str__(self) -> str:
        return f"n{self.id}@{self.host}:{self.port}"
