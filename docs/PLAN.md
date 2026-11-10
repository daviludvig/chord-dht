# Project plan

Task descriptions live in [GitHub issues](https://github.com/daviludvig/chord-dht/issues),
grouped by milestone. This file holds only what issues express poorly: who we
are, what depends on what, and how we agreed to work.

The protocol is specified in [`PROTOCOL.md`](PROTOCOL.md). It is the contract
every issue refers to — read it before opening any of them.

## Assignment

INE5418, Trabalho 2: a 10–12 minute seminar on theme 12, *replicação de dados
em redes P2P, com busca e indexação distribuída (DHT do Chord)*, plus a working
example application. The brief asks the talk to cover:

1. a short introduction to the technique;
2. how the protocol works, at a high level;
3. its guarantees and the failure model adopted;
4. a short demo of an example application, showing the protocol at work.

After the talk, the professor and classmates question **each member**. We hand
in, through Moodle, the slides, the code and a README with the build and run
steps for every process, in a zip named `GrupoN-NomeA-NomeB-....zip`.

## Group

| Name                          | Enrolment |
| ----------------------------- | --------- |
| Marcos Laureano Lacava        | 22100634  |
| Clara Rosa Oliveira Gonçalves | 22103511  |
| Davi Ludvig Longen Machado    | 23100473  |
| Julia Macedo de Castro        | 23250860  |

These names must appear verbatim in `README.md` and on the title slide. The brief is explicit
that names absent from the delivered artifacts are not graded.

## Milestones

| Milestone             | Issues    | Outcome                                                   |
| --------------------- | --------- | --------------------------------------------------------- |
| M0 — Foundation       | #1–#4     | Ids and intervals, wire layer, local store, ring launcher. |
| M1 — Walking skeleton | #5        | A ring of eight nodes, built by joins, answers `put`/`get` end to end. Everything after it widens it. |
| M2 — Chord            | #6–#9     | `O(log N)` lookups, crash tolerance, replication on `R` nodes, a replica-aware client. |
| M3 — Application      | #10, #11  | The distributed index of a book, and the ring visualizer the video shows. |
| M4 — Delivery         | #12–#15   | Evidence, slides, the recorded demo, README and the zip.       |

## Dependency graph

```
#1 scaffolding, constants, ids
 ├─ #2 wire ────────┐
 ├─ #3 store ───────┤
 └─ #4 ring launcher┤
                    │
       #5 walking skeleton ── join + stabilize, successor-only lookup,
        │                     PUT/ADD/GET at the owner, no replication
        │
        │  everything below widens the skeleton; nothing rewrites it
        │
 ┌──────┼──────────────┬───────────────┬──────────────┐
 #6 fingers            #8 replication  #9 client      #10 application
 │                     │               │              │
 #7 crash tolerance    │               #11 visualizer │
 └──────┬──────────────┴───────────────┴──────────────┘
        #12 integration tests and evidence
        │
        #14 demo recording ── #15 README and zip

#13 slides runs alongside everything: theory frames from day one,
    demo frames once #10 and #11 have output to show.
```

## Tracks

Who takes which issue is tracked with GitHub assignees. The tracks below are the
default split; each track owns its modules, which keeps merge conflicts rare,
and presents the part of the talk it built.

| Track                   | Issues            | Modules                                   | Presents                         |
| ----------------------- | ----------------- | ----------------------------------------- | -------------------------------- |
| A — Routing             | #1, #6, #7        | `core/constants.py`, `core/ids.py`, `core/log.py`, `ring/` | Consistent hashing, fingers, lookup, stabilization |
| B — Replication         | #3, #8            | `data/`                                   | Replication, the crash scenario, guarantees and failure model |
| C — Wire and client     | #2, #9, #15       | `core/wire.py`, `client.py`, `cli.py`     | Introduction, implementation     |
| D — Tooling and app     | #4, #10, #11, #12 | `scripts/`, `app/`, `tools/`, `tests/`    | Application and recorded demo    |

#5, #13 and #14 belong to everyone.

```
chord/
├── core/    constants, ids, log, wire, noderef
├── ring/    routing, maintenance
├── data/    storage, replication
├── node/    __main__, state, handlers
├── client.py
└── cli.py
app/         book, library
tests/       cluster, stub_node, test_*
```

The modules of tracks A, B and C live under `chord/`. `core/` is the base that
every other module imports, and it imports nothing above it. `ring/` and `data/`
never import `chord.node`: they receive the node as a parameter, which keeps the
imports free of cycles. Each module is created by the issue that implements it,
in the place given here; there are no placeholders.

`chord/node/` — the state and its lock, the outgoing calls, the request dispatch
and the maintenance thread — is written together in #5, along with
`core/noderef.py` and `tests/cluster.py`. `__main__.py` keeps the command
`python3 -m chord.node` working and holds only the flags and the start, because
a module run with `-m` is loaded a second time when something imports it. After
#5, each track only adds a handler or a periodic task to `chord/node/`; agree in
the PR thread before changing anything else in it.

## Sequencing

- **#1 lands first.** It is half a day of work and every other
  module imports `core/constants.py` and `core/ids.py`. #2, #3 and #4 then proceed in
  parallel: they are leaf modules with unit tests and no peers to talk to.
- **#5 comes next, and the whole group builds it.** It is a walking skeleton:
  eight real processes joining a real ring, talking the real wire format,
  answering `put` and `get` through the real client. It settles every decision
  that is expensive to change later — the thread model, the lock rule of
  PROTOCOL §3.5, the log format, the CLI — while the ring is still simple enough
  to debug from the log lines. Only after it is green does the work split, and
  from there every issue adds a structure or a guard around a seam that already
  exists.
- **#6 and #7 are one person's, or one pair's.** Both change the lookup loop
  (§6.2): #6 makes the candidates come from fingers, #7 makes the loop survive a
  dead candidate. Done in parallel by two people, they collide in the same
  function.
- **#8 and #9 meet at the replica count and the per-replica read.** The
  replication owner and the client owner agree on the `GET` output early
  (PROTOCOL §9), because the demo prints it.
- **#10 does not wait for M2.** The application only needs `put`, `add` and
  `get`, which exist after #5. It runs against an unreplicated ring first and
  gains fault tolerance for free when #8 merges. It is the schedule's slack.
- **#11 waits for #9.** The visualizer walks the ring with the method of
  `Client` that `cli ring` uses, and the video shows it beside the terminal.
- **#12 is where the guarantees become evidence.** Each guarantee in PROTOCOL
  §10.2 gets a test, and the terminal output of the crash test is kept as text:
  the video is checked against it, and the speaker narrates it if the video
  does not play.
- **#14 is recorded last.** The video shows the final behaviour, so it waits for
  #6 to #12. Any later change to what the video shows means recording it again.

Everyone answers questions about the whole system, not only the part they
wrote. Budget time before the rehearsal for each person to read the modules they
did not implement, and use #14 to drill the questions below.

## The talk

Twelve minutes at most, so the slides carry diagrams and the speaker carries
the detail. The deck is `docs/slides/slides.tex` (#13). The audience may not know
the problem, so the talk opens with figures: the problem first, then each of the
three answers with a figure of why it is not enough. The third answer is the DHT in
general, and Chord comes after it, as one DHT among others. Then comes the theory
of Chord, with no mention of our choices, and only then our implementation.

| Part                                   | Time  | Track |
| -------------------------------------- | ----- | ----- |
| Problem: finding a key among N peers; index server, flooding, DHT | 1.5 min | C |
| Chord as a DHT, how to read the figures, consistent hashing, why successors are slow, the finger table, a lookup on the reference ring, why it is fast | 2.75 min | A |
| Join and stabilization                 | 0.75 min | A |
| Failures and replication in Chord      | 0.5 min | B |
| Our implementation: inside a node, a query on the ring, finding the owner, getting the data | 1 min | C |
| Our replication; the owner crashes     | 1.25 min | B |
| Failure model and guarantees           | 0.75 min | B |
| Application and recorded demo          | 2.5 min | D |
| Limits and closing                     | 0.25 min | D |

The demo is recorded, not run live, which the professor accepts: the video plays
in its slot and the speaker narrates over it, so a failure in the room cannot
cost us those minutes. Each of its steps points to the frame that explains it
(`docs/DEMO.md`). It uses the reference ring (PROTOCOL §2.4) so that the ids on
the slides are the ids on the screen. It shows real processes and a real `kill`,
in one terminal session; the only cut is the wait while the book is indexed. The
video stays out of the repository: keep it on the presenting laptop, with a copy
on another member's.
If the video does not play, the backup slide shows the visualizer before and
after the crash (#11) and the speaker narrates the output recorded in #12. Keep
the ring ready to run on the same laptop, because the questions may ask for
something the video does not show.

The demo indexes *Frankenstein* (PROTOCOL §13), which is public domain and plain
text. The application indexes it by paragraph, so a search prints passages of
the book: about 700 `doc:` keys, about 6,900 `kw:` keys and about 31,000 `ADD`
calls, an estimated two minutes of indexing on loopback. No value comes near
`MAX_VALUE_BYTES`: the longest paragraph has 2.4 KB and the longest term list
about 1.5 KB.

The book stays out of the repository and the zip. Whoever runs the application
downloads it first, into the gitignored `run/`, and the README gives the command.
It is the only download the project asks for, and it needs network access once:

```
curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
python3 -m app.library index run/frankenstein.txt
```

The ring's numbers do not change. `kw:curiosity` hashes to 105, so its owner is
128, its replica set is `{128, 178, 191}`, and after 128 crashes the set is
`{178, 191, 233}`. `search curiosity fire` asks nodes 128 and 178 (`kw:fire` is
131) and returns about three passages. The keys on the slides are words a Brazilian
audience reads easily, such as `curiosity`, and not names from the book.

## Course alignment

The lecture material is in `docs/sources/` (gitignored — it is the professor's,
not ours). These points connect the course to our design and are worth using in
the talk and the answers.

**We cite one version of Chord.** The slides and the protocol cite only the journal
version [Stoica et al., "Chord: A Scalable Peer-to-Peer Lookup Protocol for Internet
Applications", IEEE/ACM Transactions on Networking, 11(1):17–32, 2003, DOI
10.1109/TNET.2002.808407], by section and theorem number. The PDF the professor
posted in Unit 1's support material ("Chord (P2P)") is the earlier SIGCOMM 2001
version, whose numbering differs: if the professor checks a claim against it, point
to the journal version. Keep a copy in `docs/sources/chord_ton2003.pdf`; one is at
https://www.cs.unc.edu/~jasleen/Courses/COMP631/papers/chord-ton.pdf.

**Gnutella is the contrast.** Unit 1 also posts the Gnutella 0.4 protocol. Its
search floods the overlay; Chord's routes in `O(log N)` hops and, in a stable
ring, finds every key that exists. Use it for the introduction slide, and be ready for the converse
question: flooding supports keyword and partial-match search natively, a DHT
only exact keys — which is precisely why our application builds an inverted
index on top of the DHT (PROTOCOL §13).

**Zave corrects Chord.** Zave [ACM SIGCOMM CCR, 2012] shows that the versions
published until then are not correct, and Zave [IEEE Transactions on Software
Engineering, 2017] proves a corrected one.

**The failure model uses the course's vocabulary.** Deck 20 (*Modelos de
Sistema*) and the support readings of Unit 3 (Schneider, *What good are models
and what models are good?*; Avižienis et al., *Basic concepts and taxonomy of
dependable and secure computing*) define the failure classes. Before writing the
failure model slide, read deck 20 and name our assumptions (PROTOCOL §10.1) with
its terms.

**Our replication is a per-key primary/backup.** The owner serializes the writes
to a key and pushes them to its successors before replying: primary/backup, with
the successor order as the backup order. Other groups present primary/backup,
chain replication and CRDTs in the same weeks (themes 1, 2 and 10). Expect the
comparison, and see the questions below.

**Our RPC is hand-written on purpose.** Unit 2 covers RPC and RMI, and Python
ships `xmlrpc`. We use one JSON line per message over TCP (PROTOCOL §3) because
every message is readable in a log, timeouts are explicit per call — the failure
detector depends on them — and the format does not tie the protocol to Python.

## Expect these questions

Every member should be able to answer each of these without notes. #14 turns
this list into a drill.

1. **Why not flood the query, like Gnutella?** Cost: `O(N)` messages per query
   against `O(log N)` hops, and flooding with a TTL may miss an existing key.
   What we give up: search by keyword or substring, which we rebuild with the
   inverted index.
2. **What if two nodes hash to the same id?** With `M = 8` this is likely in a
   large ring. The second node finds the collision at join and exits
   (PROTOCOL §7.2); `--id` sets the id by hand. With 160 bits it never happens
   in practice.
3. **The owner crashes after storing a write but before replicating it. What
   happens?** The client got no reply, so the write was never acknowledged, and
   the client retries against the new owner. A replica that did receive it
   keeps it; versions decide which copy survives (§8.2).
4. **Is a read after a write guaranteed to see it?** In a stable ring, yes
   (G5). While the ring repairs itself, no: the model is eventual consistency,
   not linearizability (§10.3). Know the exact window in which an update can be
   lost.
5. **Why a successor list and not just one successor?** One crash would cut the
   ring: the predecessor of a dead node would have no way forward. With `r`
   entries, `r − 1` consecutive crashes are survivable (G3).
6. **What about a network partition?** Not handled: each side can heal into a
   separate ring (§10.3). The paper leaves it as future work (its §VI).
7. **Is Chord itself correct?** Not as published until 2012. Zave showed, under
   the same assumptions as the Chord papers, that joins and failures can leave the
   ring disordered or split in two. In 2017 she proved a corrected version, just
   as efficient. We follow the original, so we inherit the limit (§10.3).
8. **Why iterative lookups?** Timeouts do not nest, and the caller sees the
   path (§6).
9. **How is this different from primary/backup or chain replication?** It is
   primary/backup per key range, with the primary chosen by the hash and changed
   by the ring itself when it crashes. There is no reconfiguration service, as
   chain replication assumes, and no ordering between replicas beyond versions.
10. **Your `kw:` sets lose an `ADD` when two nodes both believe they are the
    owner. How would you avoid that?** Merge lists by union instead of by
    version: the value becomes a grow-only set, a CRDT, and concurrent adds
    commute. Theme 10 covers it.
11. **How is load balanced?** Consistent hashing gives each node about `K/N`
    keys, with variance; the paper's virtual nodes (its §V-B) reduce it. We did not
    implement them. In the demo, the book's terms range from about 180 on node 1
    to about 1,360 on node 178, because node 1's arc is 7 ids wide and node
    178's is 50.
12. **What does `M = 8` change?** Only the size of the ids. Routing, the number
    of hops and the replication are the same with 160 bits.
13. **The book has about 6,900 terms and the ring has 256 ids. Do they collide?**
    Yes, about 27 terms per id, and it is harmless: the id only picks the owner,
    and the store is keyed by the full string (§8.1).
14. **What happens if a crashed node restarts?** It uses the same port thanks to
    `allow_reuse_address`, so it gets the same id, but it starts empty. If the ring
    has not noticed the crash yet — a lookup or its successor still lists the id —
    it exits and says to try again; after that it joins, and the handoff gives it
    its keys back (PROTOCOL §7.2, §8.9).
15. **Why is `check_predecessor` needed?** `NOTIFY` only accepts a closer
    predecessor. After 128 crashes, 85 is not in `(128, 178)`, so without clearing
    the dead pointer node 178 would never accept 85 and never own the range (§7.5).

## Working agreement

- One branch per issue: `<issue-number>-short-slug`. One PR per issue, closing
  it with `Closes #N`.
- Everything — code, comments, commit messages, identifiers, docs — in English.
  The slides are in Portuguese, the language of the talk.
- Python ≥ 3.10 and the standard library only: no `pip install`, no
  `requirements.txt`. The README must run on a lab machine as it is.
- Tests use `unittest`. No PR merges without `python3 -m unittest discover -s
  tests` passing and the issue's acceptance criteria demonstrably met. Paste the
  terminal output into the PR.
- Modules have no author header, and comments do not cite PROTOCOL.md: issues and
  PRs do.
- Respect the two rules of PROTOCOL §3.5. A deadlock caused by a lock held
  across an RPC shows up only under load and is miserable to find.
- Log through the helper in `chord/core/log.py` with the event names of PROTOCOL
  §11.1. The demo and the runbook rely on them.
- `docs/slides/slides.pdf` is committed so the deck can be read on GitHub.
  Rebuild it in the same commit as any change to the slide sources; on a merge
  conflict in the PDF, rebuild it instead of picking a side.
- Capture terminal output while running acceptance tests and paste it into the
  PR. That output is the demo's evidence and cannot be reconstructed
  convincingly afterwards.
