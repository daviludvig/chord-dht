# Chord DHT

A peer-to-peer key-value store built on the Chord protocol. Nodes form a ring
by consistent hashing, find the node responsible for a key in `O(log N)` hops
through finger tables, and keep every item on three consecutive nodes, so the
data and the ring survive node crashes. On top of it, a small application
builds a distributed keyword index over a catalogue of papers and searches it.
Written in Python with the standard library only.

INE5418 — Computação Distribuída — 2026/2, Trabalho 2 (seminário, tema 12)

- _to do: full names and enrolment numbers, exactly as in docs/PLAN.md_

> **Status:** specification only. The protocol is in
> [docs/PROTOCOL.md](docs/PROTOCOL.md), the work plan in
> [docs/PLAN.md](docs/PLAN.md), the tasks in the GitHub issues. The commands
> below are the interface the code will implement (PROTOCOL.md §12).

## Requirements

Python 3.10 or later. Nothing to install.

## Run

```sh
# a ring of eight nodes on 127.0.0.1:7400..7407, in the background
python scripts/ring.py up 8

# the ring as the nodes see it
python -m chord.cli ring

# store and read a key; get shows what every replica answered
python -m chord.cli put greeting '"hello"'
python -m chord.cli get greeting
python -m chord.cli lookup greeting

# the example application
python -m app.library index app/papers.json
python -m app.library search byzantine fault

# crash the owner of kw:byzantine (node 128) and search again
python scripts/ring.py kill 7404
python -m app.library search byzantine fault

python scripts/ring.py down
```

A single node, by hand:

```sh
python -m chord.node --port 7400                         # creates a ring
python -m chord.node --port 7401 --join 127.0.0.1:7400   # joins it
```

## Test

```sh
python -m unittest discover -s tests
```

## Slides

```sh
cd docs/slides && latexmk -pdf slides.tex
```
