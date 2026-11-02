# Chord DHT

A peer-to-peer key-value store built on the Chord protocol. Nodes form a ring
by consistent hashing, find the node responsible for a key in `O(log N)` hops
through finger tables, and keep every item on three consecutive nodes, so the
data and the ring survive node crashes. On top of it, a small application
builds a distributed keyword index over the paragraphs of *Frankenstein* and
searches it.
Written in Python with the standard library only.

- Marcos Laureano Lacava (22100634)
- Clara Rosa Oliveira Gonçalves (22103511)
- Davi Ludvig Longen Machado (23100473)
- Julia Macedo de Castro (23250860)

## Requirements

Python 3.10 or later. Nothing to install. `curl` and network access, once, to
download the book.

## Run

```sh
# a ring of eight nodes on 127.0.0.1:7400..7407, in the background
python3 scripts/ring.py up 8

# the ring as the nodes see it
python3 -m chord.cli ring

# store and read a key; get shows what every replica answered
python3 -m chord.cli put greeting '"hello"'
python3 -m chord.cli get greeting
python3 -m chord.cli lookup greeting

# the example application; the book is not in the repository, so download it first
curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
python3 -m app.library index run/frankenstein.txt
python3 -m app.library search curiosity fire

# crash the owner of kw:curiosity (node 128) and search again
python3 scripts/ring.py kill 7404
python3 -m app.library search curiosity fire

python3 scripts/ring.py down
```

A single node, by hand:

```sh
python3 -m chord.node --port 7400                         # creates a ring
python3 -m chord.node --port 7401 --join 127.0.0.1:7400   # joins it
```
