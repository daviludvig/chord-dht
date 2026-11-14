# Chord DHT — Protocol v1

Specification for the node, the client and the example application. This
document is the contract: every implementation issue refers back to a section
here. If the code and this file disagree, the code is wrong until this file is
amended by a PR. Code comments do not cite this file; issues and PRs do.

The design follows the Chord paper [Stoica et al., "Chord: A Scalable Peer-to-Peer
Lookup Protocol for Internet Applications", IEEE/ACM Transactions on Networking,
11(1):17–32, 2003] — consistent hashing (§IV-B), finger tables (§IV-D),
stabilization (§IV-E-1) and successor lists (§IV-E-3) — with the replication
scheme the paper suggests in §IV-E-3: store each key at the `R` nodes that succeed
it. Where we deviate, the section says so and why. Sections of the paper have
Roman numerals; sections of this document have Arabic ones.

"MUST" and "MUST NOT" mark rules another member's code relies on. Everything
else is a recommendation.

---

## 1. Constants

All of these live in `chord/core/constants.py` and nowhere else. Two nodes with
different values for `M`, `SUCCESSOR_LIST_LEN` or `REPLICATION_FACTOR` cannot
share a ring.

| Name                  | Value        | Rationale                                                         |
| --------------------- | ------------ | ----------------------------------------------------------------- |
| `PROTOCOL_VERSION`    | `1`          | Returned by `PING`; a joining node refuses a ring with another value. |
| `M`                   | `8`          | Bits per identifier, so ids are `0 .. 255`. SHA-1 gives 160; 8 keeps ids readable on a slide and in a log line. Nothing else depends on the value. |
| `RING_SIZE`           | `2 ** M`     | 256.                                                              |
| `DEFAULT_HOST`        | `127.0.0.1`  |                                                                   |
| `DEFAULT_PORT`        | `7400`       | First node of the reference ring (§2.4).                          |
| `SUCCESSOR_LIST_LEN`  | `3`          | `r` in the paper. The ring survives `r − 1` consecutive crashes between two stabilization rounds (§10). |
| `REPLICATION_FACTOR`  | `3`          | `R`: copies of every item, the owner included. MUST be `<= SUCCESSOR_LIST_LEN`, because the replica set is read from a successor list (§6.4). |
| `STABILIZE_INTERVAL`  | `1.0` s      | §7.3.                                                             |
| `CHECK_PRED_INTERVAL` | `1.0` s      | §7.5.                                                             |
| `FIX_FINGER_INTERVAL` | `0.5` s      | One finger per tick, so the whole table is refreshed every 4 s (§7.6). |
| `REPLICATE_INTERVAL`  | `5.0` s      | Periodic safety net; neighbour changes trigger a push at once (§8.7). |
| `RPC_TIMEOUT`         | `0.5` s      | Node-to-node connect plus reply. Loopback and LAN round trips are far below 1 ms. |
| `CLIENT_TIMEOUT`      | `5.0` s      | Client-to-node. A `FIND_SUCCESSOR` may need several RPCs with fallbacks (§6.2). |
| `CLIENT_RETRIES`      | `5`          | Attempts per client operation, waiting `BACKOFF` between them (§9). |
| `BACKOFF`             | `(0.5, 1, 2, 2, 2)` s | The client's wait before each new attempt (§9).          |
| `RETRYABLE`           | `NOT_RESPONSIBLE`, `UNAVAILABLE` | Error codes the client retries; any other error is final (§9). |
| `LOOKUP_CANDIDATES`   | `3`          | Next-hop alternatives returned by one `LOOKUP_STEP` (§6.1).       |
| `MAX_LOOKUP_RPCS`     | `32`         | Upper bound on `LOOKUP_STEP` calls in one lookup, fallbacks included. |
| `MAX_LINE_BYTES`      | `1048576`    | 1 MiB per message, newline included (§3.1).                       |
| `MAX_VALUE_BYTES`     | `65536`      | 64 KiB per stored value, measured as compact JSON (§8.4).         |
| `REPLICATE_BATCH`     | `128`        | Items per `REPLICATE` message (§8.7), so a batch stays far below `MAX_LINE_BYTES`. |

---

## 2. Identifier space

### 2.1 Hashing

```python
def chord_hash(text: str) -> int:
    digest = hashlib.sha1(text.encode("utf-8")).digest()
    return int.from_bytes(digest, "big") % RING_SIZE
```

- **Node id:** `chord_hash(f"{host}:{port}")`, where `host` is the string given
  to `--host` and `port` the listening port. `--id N` overrides it (§12.1).
- **Key id:** `chord_hash(key)` for the key string, exactly as the client sent it.

SHA-1 is used as the paper does, to spread ids uniformly, not for security.

### 2.2 Intervals

Ids live on a circle modulo `RING_SIZE`. All interval tests in the code MUST go
through these two functions in `chord/core/ids.py`; hand-written `a < x <= b`
comparisons are the classic Chord bug, because they break at the wrap from 255
to 0.

```python
def in_open(x, a, b):        # x in (a, b), clockwise
    if a < b:  return a < x < b
    if a > b:  return x > a or x < b
    return x != a            # (a, a) is the whole ring except a

def in_half_open(x, a, b):   # x in (a, b], clockwise
    if a == b: return True   # (a, a] is the whole ring
    return in_open(x, a, b) or x == b
```

| Expression              | Result | Why                                   |
| ----------------------- | ------ | ------------------------------------- |
| `in_half_open(105, 85, 128)` | `True`  | Plain case.                      |
| `in_half_open(128, 85, 128)` | `True`  | Right end included.              |
| `in_half_open(85, 85, 128)`  | `False` | Left end excluded.               |
| `in_half_open(0, 250, 1)`    | `True`  | Wraps past 255.                  |
| `in_half_open(250, 250, 1)`  | `False` |                                  |
| `in_open(7, 128, 128)`       | `True`  | One-node ring: everything but 128. |
| `in_half_open(128, 128, 128)`| `True`  | One-node ring: it owns every key. |

The clockwise distance from `a` to `b` is `(b - a) % RING_SIZE`.

### 2.3 Ownership

`successor(k)` is the first live node whose id is equal to `k` or follows it
clockwise. The node `successor(chord_hash(key))` is the key's **owner**. The
owner and the next `R − 1` nodes clockwise form the key's **replica set**.

### 2.4 Reference ring

`scripts/ring.py up 8` starts nodes on `127.0.0.1:7400 .. 7407`. Their ids are
fixed by §2.1, so every member, every test, the slides and the demo talk about
the same ring:

| Port | 7402 | 7406 | 7407 | 7404 | 7401 | 7405 | 7403 | 7400 |
| ---- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Id   |    1 |   41 |   85 |  128 |  178 |  191 |  233 |  250 |

The base port 7400 was chosen because these eight ids are spread evenly (no gap
above 50); any port works.

Worked example, used in the slides: `chord_hash("kw:curiosity") = 105`, so its
owner is node 128 and its replica set is `{128, 178, 191}`. A lookup started at
node 1 visits 1 → 85: node 1's closest finger before 105 is 85, and node 85
answers because `in_half_open(105, 85, 128)`. Started at node 233, the same
lookup visits 233 → 41 → 85. If node 128 crashes, the owner becomes 178 and the
replica set `{178, 191, 233}`.

The slides compare lookups with `kw:dead`: `chord_hash("kw:dead") = 240`, so its owner
is node 250. From node 1, with successors only, the lookup takes 6 hops, and with
fingers it visits 1 → 178 → 233.

---

## 3. Transport

### 3.1 Framing

Nodes talk over TCP. A message is one JSON object, UTF-8, followed by a single
`\n`. The object MUST NOT contain a raw newline (any `json.dumps` call without
`indent` guarantees this). A line longer than `MAX_LINE_BYTES` is answered with
`BAD_REQUEST` and the connection is closed.

The caller opens a connection, sends one request and reads exactly one response.
It may then send another request on the same connection or close it. A server
MUST keep reading requests until EOF. Callers in v1 send one request per
connection; the rule exists so that a connection pool can be added later
without a protocol change.

### 3.2 Envelope

Request: an object with a string field `op` and the fields of §5. Unknown
fields MUST be ignored.

```json
{"op": "LOOKUP_STEP", "id": 105}
```

Response, success:

```json
{"ok": true, "done": false, "candidates": [{"id": 85, "host": "127.0.0.1", "port": 7407}]}
```

Response, failure:

```json
{"ok": false, "error": "NOT_RESPONSIBLE", "message": "key id 105 not in (128, 178]"}
```

A **NodeRef** is always `{"id": int, "host": str, "port": int}`. Two NodeRefs
are the same node if and only if their ids are equal.

### 3.3 Error codes

| Code              | Meaning                                                           |
| ----------------- | ----------------------------------------------------------------- |
| `BAD_REQUEST`     | Not JSON, not an object, a missing or mistyped field, line too long. |
| `UNKNOWN_OP`      | `op` is not in §5.                                                |
| `NOT_RESPONSIBLE` | `PUT`/`ADD` reached a node that is not the key's owner (§8.3). The response also carries `predecessor`, the node's current predecessor or `null`. |
| `TYPE_MISMATCH`   | `ADD` on a key whose value is not a list.                         |
| `TOO_LARGE`       | The value, or the list after `ADD`, exceeds `MAX_VALUE_BYTES`.    |
| `UNAVAILABLE`     | A lookup ran out of live candidates or reached `MAX_LOOKUP_RPCS`. |
| `INTERNAL`        | Anything else. The message is for logs only.                      |

An error response proves that the peer is alive. Only a failed **call** (§3.4)
counts as evidence of a crash.

### 3.4 Calls, timeouts and failures

A node-to-node call applies `RPC_TIMEOUT` to the connect and again to reading
the response. A call **fails** on connection refused, timeout, connection reset,
EOF before a full line, or a response that is not valid JSON. The caller then
**suspects** the peer (§7.7) and continues as each algorithm below describes.

The client (§9) uses `CLIENT_TIMEOUT` instead.

### 3.5 Two implementation rules

1. **A node never holds its state lock while it waits on the network.** Copy
   what the RPC needs, release the lock, call, then take the lock again to
   apply the result. Otherwise node A holding its lock calls B, B's handler
   calls A, and both block forever. Stabilize calls the successor, which
   notifies back, so this would happen on the first tick.
2. **A node never connects to itself.** When the target of a call is the node's
   own id, the call goes straight to the local handler. A one-node ring calls
   itself on every stabilize tick.

The server runs one thread per connection (`socketserver.ThreadingTCPServer`), with
an accept queue of 128 connections. Python's default of 5 overflows under concurrent
calls and delays a connection past `RPC_TIMEOUT`, which makes a live node look dead.

---

## 4. Node state

| Field         | Type                     | Meaning                                                    |
| ------------- | ------------------------ | ---------------------------------------------------------- |
| `self`        | NodeRef                  | This node.                                                 |
| `predecessor` | NodeRef or `null`        | Previous node on the ring, `null` when unknown.            |
| `successors`  | list of 1 .. `r` NodeRef | Next nodes clockwise, closest first. Never empty: `[self]` when the node believes it is alone. |
| `fingers`     | list of `M` NodeRef or `null` | `fingers[i]` is the node's view of `successor(self.id + 2**i)`, for `i` in `0 .. M−1`. The paper numbers them `1 .. m`; `fingers[i]` here is its `finger[i+1]`. |
| `store`       | map key → Item           | §8.1.                                                      |

Invariants the code MUST keep: `successors` has no duplicates, and contains
`self` only when `self` is its only entry.

---

## 5. Messages

| Op               | Sent by          | Purpose                                         | Section |
| ---------------- | ---------------- | ----------------------------------------------- | ------- |
| `PING`           | node, client     | Liveness, version check                         | 5.1     |
| `GET_NEIGHBORS`  | node             | Read predecessor and successor list (stabilize) | 5.2     |
| `NOTIFY`         | node             | "I think I am your predecessor"                 | 5.3     |
| `LOOKUP_STEP`    | node             | One iteration of a lookup                       | 5.4     |
| `FIND_SUCCESSOR` | node, client     | A whole lookup, run by the receiver             | 5.5     |
| `PUT`            | client           | Replace a value                                 | 5.6     |
| `ADD`            | client           | Add a member to a list value                    | 5.7     |
| `GET`            | client           | Read the local copy                             | 5.8     |
| `REPLICATE`      | node             | Push items to a replica                         | 5.9     |
| `STATE`          | client, tools    | Dump routing state and key counts               | 5.10    |

### 5.1 `PING`

Request `{}` beyond `op`. Response:

```json
{"ok": true, "node": {"id": 128, "host": "127.0.0.1", "port": 7404}, "m": 8, "version": 1}
```

### 5.2 `GET_NEIGHBORS`

Response `{"ok": true, "predecessor": NodeRef|null, "successors": [NodeRef, ...]}`.

### 5.3 `NOTIFY`

Request `{"node": NodeRef}`. Response `{"ok": true, "accepted": bool}`. The rule
is in §7.4.

### 5.4 `LOOKUP_STEP`

Request `{"id": int}`. Response is one of:

```json
{"ok": true, "done": true,  "successors": [NodeRef, ...]}
{"ok": true, "done": false, "candidates": [NodeRef, ...]}
```

The rule is in §6.1.

### 5.5 `FIND_SUCCESSOR`

Request `{"id": int}`. The receiving node runs the lookup of §6.2 and answers:

```json
{"ok": true,
 "successors": [{"id": 128, "...": "..."}, {"id": 178}, {"id": 191}],
 "path": [1, 85]}
```

`successors[0]` is the owner of `id`; `successors[:R]` is its replica set.
`path` lists, in order, the ids of the nodes that answered a `LOOKUP_STEP`,
starting with the receiver itself. May fail with `UNAVAILABLE`.

### 5.6 `PUT`

Request `{"key": str, "value": <any JSON>}`. Response:

```json
{"ok": true, "version": [4, 128], "replicas": 3}
```

`replicas` counts the nodes that hold this version, the owner included (§8.4).
May fail with `NOT_RESPONSIBLE` or `TOO_LARGE`.

### 5.7 `ADD`

Request `{"key": str, "member": <any JSON>}`. Treats a missing key as `[]` and
appends `member` if no element equals it. Response:

```json
{"ok": true, "version": [5, 128], "replicas": 3, "added": true}
```

`added` is `false` when the member was already present; the version does not
change, but the owner still sends the item to its replicas, so `ADD` is safe to
retry. May fail with `NOT_RESPONSIBLE`, `TYPE_MISMATCH` or `TOO_LARGE`.

### 5.8 `GET`

Request `{"key": str}`. Any node answers from its own store, owner or not:

```json
{"ok": true, "found": true, "value": ["a1b2c3"], "version": [5, 128],
 "node": {"id": 178, "...": "..."}, "owner": false}
{"ok": true, "found": false, "node": {"id": 178, "...": "..."}, "owner": false}
```

`owner` says whether the answering node currently passes the ownership test of
§8.3 for this key.

### 5.9 `REPLICATE`

Request `{"items": [Item, ...]}`, at most `REPLICATE_BATCH` items. Response
`{"ok": true, "accepted": int}`, the number of items that changed the local
store (§8.6).

### 5.10 `STATE`

Request `{"keys": bool}` (default `false`). Response:

```json
{"ok": true,
 "node": NodeRef, "predecessor": NodeRef|null, "successors": [NodeRef, ...],
 "fingers": [NodeRef|null, "... M entries ..."],
 "items": {"primary": 12, "replica": 25},
 "keys": [{"key": "kw:curiosity", "id": 105, "version": [5, 128], "primary": true}]}
```

`keys` is present only when requested. `primary` means the key passes §8.3 on
this node. Nothing in the protocol depends on `STATE`; it exists for `cli ring`,
the visualizer and the tests.

---

## 6. Lookup

The paper allows an iterative or a recursive style, and its simulator resolves
lookups **iteratively** (§V-A): the node that needs the answer asks one node at a
time and moves closer to the key on every step. We do the same. A recursive lookup would chain calls whose
timeouts nest: if the third hop is slow, the first hop's call to the second
times out before the second can try an alternative, and the first then suspects
a node that is alive. Iterative steps are single calls with one timeout each,
and the node running the lookup sees the whole path, which is what the demo
prints.

### 6.1 One step: `LOOKUP_STEP(id)` at node `n`

```
s = n.successors[0]
if in_half_open(id, n.id, s.id):
    return done, n.successors
return not done, closest_preceding(id)[:LOOKUP_CANDIDATES]

closest_preceding(id):
    known = fingers (non-null) + successors, minus self, minus duplicates
    keep only nodes x with in_open(x.id, n.id, id)
    sort by clockwise distance from x.id to id, smallest first
```

`closest_preceding` is never empty when the step is not done: if
`id` is not in `(n, s]`, then `s` itself lies in `(n, id)`.

### 6.2 A whole lookup: `find_successor(id)` at node `q`

```
path = []
options = [q]                      # nodes to ask, best first
calls = 0
while options and calls < MAX_LOOKUP_RPCS:
    x = options.pop(0)
    calls += 1
    reply = LOOKUP_STEP(id) at x   # local call when x is q (§3.5)
    if the call failed:
        suspect x (§7.7); continue # fall back to the next option
    path.append(x.id)
    if reply.done:
        return reply.successors, path
    options = reply.candidates + options   # closer nodes first, old ones as fallback
fail with UNAVAILABLE
```

Every candidate is strictly closer to `id` than the node that offered it, so
without failures the loop ends at `successor(id)` in at most `N` steps, and in
`O(log N)` when fingers are correct [paper, Theorem IV.2]. When a candidate is
dead, the next option is the second-best node of the same step: the paper's "next
best predecessor among the nodes in the finger table and the successor list"
(§IV-E-3).

### 6.3 What a lookup does not check

The answer can be wrong while the ring is repairing itself: `successors[0]` may
have just crashed, or a node that joined a moment ago may not be known yet. The
lookup does not try to detect this. The owner check on writes (§8.3) and the
client's retries (§9) do.

### 6.4 `FIND_SUCCESSOR`

`FIND_SUCCESSOR` runs §6.2 on the receiving node on behalf of the caller. The
client never runs lookup steps itself, so it needs no knowledge of the ring
beyond one bootstrap address.

The replica set comes for free: the node that answers `done` is the owner's
predecessor, and its successor list is the owner followed by the next `r − 1`
nodes. That is why `R <= r` (§1).

---

## 7. Ring maintenance

### 7.1 Create

The first node starts with `predecessor = null` and `successors = [self]`.

### 7.2 Join

A node started with `--join HOST:PORT`:

1. `PING` the bootstrap. If `m` or `version` differ from its own constants, exit
   with status 2.
2. `FIND_SUCCESSOR(self.id)` at the bootstrap. If `successors[0].id == self.id`,
   the ring already has this id: exit with status 2 and say so. If the entry has
   this node's own address, it is the crashed process this one replaces, so say to
   try again in a few seconds; otherwise say to use `--id`. Then `GET_NEIGHBORS`
   at `successors[0]`: if its predecessor has this id, exit the same way. That
   successor would take our `NOTIFY` for the one it already has, and never hand
   our keys back (§8.8).
3. `successors` = the whole list that `FIND_SUCCESSOR` returned, `predecessor =
   null`. Log `JOIN`.

Nothing else. The next stabilize rounds correct the successor list, notify the
new successor, and let the predecessor adopt the new node; the successor hands
over the keys in §8.8. This is the paper's join (§IV-E-1, Figure 6), except that
the paper keeps only the first successor. A short list can lose its last live entry
to a single crash, so Zave [2017] keeps successor lists full from the start, and
the lookup already returns the list.

A process restarted on the same address gets the same id, because the id comes
from the address. While the ring still points to the crashed process, through a
lookup or through its successor's predecessor, step 2 sees that id and exits. Stabilize removes the dead entry within a few seconds (§7.3),
and then the same command joins. We do not retry by ourselves: it would add a loop
to the start of every node for a case the operator sees at once.

The assignment allows a fixed membership. We implement join anyway, because it
is how the ring is built at startup — every node except the first joins — and
because it costs no more than stabilize, which crash recovery needs regardless.
We do not implement a graceful leave: stopping a node is a crash, which the
paper allows (§IV-E-4).

### 7.3 Stabilize, every `STABILIZE_INTERVAL`

```
for s in successors:                     # first live successor
    reply = GET_NEIGHBORS at s
    if the call succeeded: break
    suspect s (§7.7)
else:
    the list is exhausted: successors = [first live finger] or [self]; log FAIL; return

x = reply.predecessor
if x is not null and in_open(x.id, self.id, s.id):
    reply_x = GET_NEIGHBORS at x
    if the call succeeded:               # a closer successor exists: adopt it
        s, reply = x, reply_x

new = [s] + reply.successors, cut before the first occurrence of self,
      duplicates dropped, at most r entries
if new != successors:
    successors = new; log SUCC; trigger a replication push (§8.7)
NOTIFY(self) at s
```

This is Figure 6 of the paper, extended to copy the successor's list as its
§IV-E-3 describes. In a ring smaller than `r`, the copied list reaches `self` and stops
there, so the list is shorter than `r`.

### 7.4 `NOTIFY(p)` at node `n`

```
if predecessor is null or in_open(p.id, predecessor.id, n.id):
    predecessor = p; log PRED; schedule a handoff to p (§8.8); trigger a push (§8.7)
    return accepted = true
return accepted = false
```

A node may become its own predecessor in a one-node ring (it notifies itself).
That is correct: `(n, n]` is the whole ring.

### 7.5 Check predecessor, every `CHECK_PRED_INTERVAL`

If `predecessor` is neither `null` nor `self`, `PING` it. If the call fails,
`predecessor = null` and log `PRED`. The next `NOTIFY` fills it again. This is the
paper's `check_predecessor` (Figure 6). Without it, a dead predecessor stays
forever, because `NOTIFY` only accepts a closer one.

### 7.6 Fix fingers, every `FIX_FINGER_INTERVAL`

Round robin over `i = 0 .. M−1`, one entry per tick, as in the paper (Figure 6):

```
start = (self.id + 2**i) % RING_SIZE
if in_half_open(start, self.id, successors[0].id):
    fingers[i] = successors[0]           # no RPC needed
else:
    fingers[i] = find_successor(start).successors[0]   # §6.2; keep the old entry if it fails
```

In the reference ring most low fingers fall inside the gap to the successor and
cost no RPC.

### 7.7 Suspecting a node

When a call to node `x` fails, the caller:

- removes `x` from `successors`; if that empties the list, it uses the first
  non-null finger other than `x`, or `[self]` if there is none;
- sets every finger equal to `x` to `null`;
- sets `predecessor` to `null` if it was `x`;
- logs `FAIL x.id`, once per removal.

Suspicion is not remembered. Under crash-stop (§10) a dead node never answers
again, so removing its references is enough. A live node suspected by mistake —
it was slow, not dead — comes back through the next stabilize, notify or
finger fix.

---

## 8. Storage and replication

### 8.1 Items and versions

```json
{"key": "kw:curiosity", "value": ["a1b2c3", "d4e5f6"], "version": [5, 128]}
```

`version` is `[counter, writer_id]`: `counter` grows by one on every write to
the key, `writer_id` is the id of the owner that made the write. Versions are
compared as tuples, counter first, so two different versions never tie.

### 8.2 Merge

```
merge(local, incoming):
    if local is absent or incoming.version > local.version:
        store incoming; return changed
    return unchanged
```

`merge` is idempotent, commutative and associative: replicas converge to the
highest version they have received, whatever the order and however many times
each push arrives. Every path that writes a replica — synchronous replication,
the periodic push and the handoff — goes through this one function.

### 8.3 Ownership

A node is **responsible** for key id `k` when `predecessor` is `null`, or
`in_half_open(k, predecessor.id, self.id)`. `PUT` and `ADD` on a key the node is
not responsible for MUST fail with `NOT_RESPONSIBLE`.

Accepting writes while `predecessor` is `null` is deliberate. The predecessor is
`null` only just after a join or just after the predecessor crashed; in both
cases the keys that reach this node through lookups are, with high probability,
its own, and refusing them would make every write fail for up to one stabilize
round after each crash.

The items whose key id passes this test are the node's **primary** items; the
rest are **replica** items.

### 8.4 Write path at the owner

```
check responsible, else NOT_RESPONSIBLE
with the store lock:
    cur  = store.get(key)
    value = new value (PUT) or cur.value + [member] (ADD), checked against
            TYPE_MISMATCH and TOO_LARGE
    item = {key, value, version: [(cur.counter if cur else 0) + 1, self.id]}
           (an ADD of a member already present keeps cur unchanged)
    store[key] = item
# lock released (§3.5)
acks = number of nodes among successors[0 .. R−2], self excluded,
       that answered REPLICATE {items: [item]} within RPC_TIMEOUT
reply ok, version, replicas = 1 + acks
```

The owner serializes the writes to a key, so the counter only grows. It replies
only after every replica has answered or timed out, so `replicas == R` means the
write is on `R` nodes when the client sees it. Fewer than `R` is still a
success: the client prints the count, and the push in §8.7 completes the copies
once the ring has repaired itself.

### 8.5 Read path

`GET` answers from the local store on any node. The client asks the whole
replica set and keeps the highest version (§9); a node does not forward reads.

### 8.6 `REPLICATE` at any node

`merge` each item; `accepted` counts the ones that changed the store. No
ownership check: the sender knows why it is pushing, the receiver does not need
to.

### 8.7 Replication push

Triggered by a change of `predecessor` or `successors`, and every
`REPLICATE_INTERVAL` regardless. It runs on the maintenance thread, never inside
a request handler.

```
if predecessor is null: skip         # our range is unknown for at most one round
for each primary item (§8.3), in batches of REPLICATE_BATCH:
    REPLICATE at each of successors[0 .. R−2], self excluded
```

This is what restores `R` copies after a crash. When owner `o` of key `k` dies,
its successor `s` already holds `k`: it was the first replica. Within one
stabilize round, `s` loses `o` as predecessor (§7.5) and gets `o`'s predecessor
through `NOTIFY` (§7.4). Its range now covers `k`, the predecessor change
triggers a push, and `k` reaches the node that has just entered the replica set.
In the reference ring, after node 128 crashes, node 178 becomes the owner of
`kw:curiosity` and pushes it to 191, which has it already, and to 233, which did
not.

### 8.8 Handoff on join

When `NOTIFY` makes `p` the new predecessor of `n`, `n` sends `p` every item
whose key id is **not** in `(p.id, n.id]`, in batches, with `REPLICATE`.

When `p` is a node that just joined between `n`'s old predecessor and `n`, these
are exactly the keys `p` now owns, and `n` keeps its copies as the first replica.
When `p` is instead the node behind a predecessor that crashed, the same rule
sends `p` copies it already has, which `merge` ignores. One rule, no special
cases.

### 8.9 What we never do

- **Delete.** There is no delete operation. Tombstones would be needed to keep a
  deleted key from coming back through a stale replica.
- **Collect garbage.** A node that falls out of a key's replica set keeps its
  copy. It is harmless (reads ask the replica set only, and versions keep it
  from winning) and costs only memory.
- **Recover a crashed node's state.** A restarted process starts empty and joins
  like any other node, with the same id if it uses the same address (§7.2); the
  handoff fills it.

---

## 9. Client behaviour

The client library (`chord/client.py`) is used by `chord.cli` and by the
application. It holds a list of bootstrap addresses and tries them in order
until one answers.

- **Lookup:** `FIND_SUCCESSOR(chord_hash(key))` at a bootstrap node.
- **`put` / `add`:** look up, then send to `successors[0]`. On an error in
  `RETRYABLE` (`NOT_RESPONSIBLE`, or `UNAVAILABLE` from a lookup) or a failed
  call, wait for the next `BACKOFF` delay, look up again and resend, up to
  `CLIENT_RETRIES` attempts. Report the `replicas` count to the caller.
- **`get`:** look up, then send `GET` to every node of the replica set
  (`successors[:R]`). Return the answer with the highest version, together with
  what each replica answered. `found` is false only if no replica has the key.
  If every call fails, retry as for `put`.

Reading the whole replica set costs `R` calls and buys two things: a read
survives the owner's crash with no waiting, and right after a join or a crash,
when one copy may be missing or old, the highest version still wins. The demo
prints the per-replica answers, which makes the replication visible.

---

## 10. Failure model and guarantees

This section is the source for the "garantias e modelo de falha" slide.

### 10.1 What we assume

- **Crash-stop nodes.** A node works correctly until it stops, and never comes
  back. Restarting the process creates a new node, empty, with the same id if it
  uses the same address (§8.9).
- **Reliable channels, no partitions.** Between two live nodes, TCP delivers
  messages intact and in order. The network does not split.
- **Timeouts reveal crashes.** On a LAN, a live node answers within
  `RPC_TIMEOUT`, so a failed call means the peer crashed. If this is violated,
  a slow node is suspected by mistake; §7.7 makes that temporary.
- **No Byzantine behaviour.** Nodes do not lie, forge ids or create many
  identities (Sybil). There is no authentication.
- **Unique ids.** Two live nodes never share an id (§7.2 refuses the second).

### 10.2 What we guarantee

| # | Guarantee | Basis |
| - | --------- | ----- |
| G1 | Some time after the last join, every successor pointer is correct and every lookup returns `successor(id)`. After crashes the same holds once stabilize has run, provided G3's condition held. | Paper, Theorem IV.3 (joins) and §IV-E-3 (failures); §7.3 |
| G2 | With correct fingers, a lookup contacts `O(log N)` nodes. With only correct successors it is still correct, in `O(N)` steps. | Paper, Theorem IV.2; §6.2 |
| G3 | The ring stays connected while fewer than `r` consecutive nodes crash between two stabilize rounds of their predecessor. | Paper, §IV-E-3; §7.3 |
| G4 | A write acknowledged with `replicas == R` survives the crash of up to `R − 1` nodes of its replica set before the push of §8.7 restores the copies. | §8.4, §8.7 |
| G5 | Every replica of a key converges to the highest version written. In a stable ring, a `get` after an acknowledged `put` returns that write or a later one. | §8.2, §8.4, §9 |

With the constants of §1: the ring and the data both tolerate two crashes in a
row, and lose data only if three consecutive nodes crash within the few seconds
it takes the push to make new copies.

G1 and G3 also need at least `r + 1 = 4` live nodes. With fewer, a successor list
cannot hold `r` distinct entries, and Zave [2017] shows that the repair then has
no redundancy to rely on. The critical assumption, in her words, is that a member
always has a live successor in its list.

The paper's Theorems IV.5 and IV.6 are a different, probabilistic result: with each
node failing with probability 1/2, lookups still work if `r = Ω(log N)`. Our `r = 3`
equals `log2 8`, but "with high probability" says little about eight nodes, so G3
rests on the count above and not on them.

### 10.3 What we do not guarantee

- **Linearizability.** While the ring repairs itself, a read can return an old
  version, and two nodes can both believe they own a key. Two writes accepted by
  two owners in that window get versions with the same counter; the higher
  writer id wins and the other write is lost. The model is eventual
  consistency, as in Dynamo [DeCandia et al., 2007].
- **Partitions.** If the network splits, each side can repair itself into its
  own ring, and nothing merges them back.
- **Correctness under every failure pattern.** Zave [2012] modelled Chord in
  Alloy and showed that, under the same assumptions as the Chord papers, no
  version published until then is correct: some sequences of joins and failures
  leave the ring permanently disordered or split in two. Our maintenance follows
  the paper, so it inherits that limit. Zave [2017] proves a corrected protocol,
  as efficient as the original. We do not implement it, because it changes the
  whole of ring maintenance.

---

## 11. Observability

### 11.1 Log lines

Each node writes one line per event to standard output:

```
HH:MM:SS.mmm n<id> <EVENT> <details>
```

```
14:02:11.305 n85 FAIL 128
14:02:11.306 n85 SUCC [128, 178, 191] -> [178, 191, 233]
14:02:11.871 n178 PRED 128 -> null
14:02:12.310 n178 PRED null -> 85
14:02:12.312 n178 REPL push 14 items -> 191, 233
14:02:15.020 n178 PUT kw:curiosity v[6,178] replicas=3
```

| Event     | When                                                   |
| --------- | ------------------------------------------------------ |
| `START`   | Server listening; id, address.                         |
| `JOIN`    | Joined through a bootstrap; the successor found.       |
| `SUCC`    | Successor list changed; old → new ids.                 |
| `PRED`    | Predecessor changed; old → new id or `null`.           |
| `FAIL`    | A node was suspected (§7.7).                           |
| `PUT`/`ADD` | Owner wrote a key; version and replica count.        |
| `REPL`    | A push changed at least one replica; item count, targets. |
| `HANDOFF` | Items sent to a new predecessor (§8.8).                |
| `FINGER`  | A finger changed. Only with `--verbose`.               |
| `LOOKUP`  | A lookup finished; id and path. Only with `--verbose`. |

The event names are part of the contract: the demo runbook greps for them.

### 11.2 `STATE`

See §5.10. `cli ring` starts at one node and follows `successors[0]` through
`STATE` calls until it returns to the start, so it shows the ring as the nodes
see it, not as it should be.

---

## 12. Process interfaces

Every program runs from the repository root with Python ≥ 3.10 and the standard
library only.

### 12.1 Node

```
python3 -m chord.node [--host 127.0.0.1] [--port 7400] [--join HOST:PORT] [--id N] [--verbose]
```

Without `--join` it creates a ring (§7.1). Exit status 2 on a usage error, an id
collision, a ring that still lists this id (§7.2) or a version mismatch; 1 when the
bootstrap or the successor does not answer, or the port is taken.

### 12.2 Client

```
python3 -m chord.cli [--node HOST:PORT] lookup KEY
python3 -m chord.cli [--node HOST:PORT] put KEY VALUE      # VALUE parsed as JSON, else taken as a string
python3 -m chord.cli [--node HOST:PORT] add KEY MEMBER
python3 -m chord.cli [--node HOST:PORT] get KEY
python3 -m chord.cli [--node HOST:PORT] ring
python3 -m chord.cli [--node HOST:PORT] state [--keys]
```

`--node` defaults to `127.0.0.1:7400` and may be repeated for more bootstrap
addresses.

### 12.3 Application

```
python3 -m app.library [--node HOST:PORT] index FILE.txt
python3 -m app.library [--node HOST:PORT] search TERM [TERM ...]
python3 -m app.library [--node HOST:PORT] show DOC_ID
```

### 12.4 Ring launcher

```
python3 scripts/ring.py up [N]         # N nodes on ports 7400 .. 7400+N-1, default 8
python3 scripts/ring.py start PORT     # one more node, joining 7400 (or the first live one)
python3 scripts/ring.py kill PORT ...  # crash: no clean shutdown
python3 scripts/ring.py status
python3 scripts/ring.py down
```

Nodes run in the background, log to `run/logs/node-PORT.log`, and their pids are
kept in `run/ring.json`. `up` starts the first node, then the others one by one,
each joining the first. `down` removes nothing else from `run/`, where the book
of §13 lives.

### 12.5 Visualizer (PLAN.md #11)

```
python3 -m tools.viz [--node HOST:PORT] [--port 8080]
```

---

## 13. Example application: distributed index of a book

A search over the paragraphs of *Frankenstein* (Project Gutenberg eBook #84),
stored entirely in the DHT. It shows the point of the theme: the index itself is
distributed, so every search term is resolved by a different node.

The book is not in the repository or in the delivered zip. Whoever runs the
application downloads it first, into the gitignored `run/`:

```
curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
```

### 13.1 Keys

| Key              | Value                                    | Written with |
| ---------------- | ---------------------------------------- | ------------ |
| `doc:<doc_id>`   | `{"section": str, "paragraph": int, "text": str}` | `PUT` |
| `kw:<term>`      | list of `doc_id`                         | `ADD`, one call per term and paragraph |

`doc_id` is the first 12 hex digits of SHA-1 of the paragraph's text, so indexing
the same file twice writes the same keys. `ADD` is idempotent (§5.7), so re-indexing is
harmless.

### 13.2 Paragraphs and terms

`index` reads only the book: it drops the Project Gutenberg header and footer
(the `*** START` and `*** END` lines) and the table of contents, splits the text
at the `Letter N` and `Chapter N` headings, and each section at blank lines.
Paragraphs of 80 characters or fewer are skipped.

Terms are the words of the paragraph, normalized: Unicode NFKD, accents dropped, lowercased, split on anything that is not `a-z` or `0-9`, words
shorter than 3 letters and the stop words in `app/book.py` removed.

### 13.3 Search

`search curiosity fire` reads `kw:curiosity` and `kw:fire` (two lookups that end at
nodes 128 and 178 in the reference ring), intersects the two lists, and reads
`doc:<id>` for each result. For each term it prints the owner, the lookup path
and the replica answers, so the audience sees which nodes did the work. For each
result it prints the section and the start of the passage; `show` prints all of
it.
