# Chord DHT

A peer-to-peer key-value store built on the Chord protocol, with replication,
and a keyword search over the paragraphs of *Frankenstein* stored in it.

- Marcos Laureano Lacava (22100634)
- Clara Rosa Oliveira Gonçalves (22103511)
- Davi Ludvig Longen Machado (23100473)
- Julia Macedo de Castro (23250860)

## Requirements

Python 3.10 or later. Nothing to install or compile.

## Run

From the repository root:

```sh
python3 scripts/ring.py up 8        # eight nodes in the background; wait about 15 s
python3 -m chord.cli ring           # the ring as the nodes see it

curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
python3 -m app.library index run/frankenstein.txt
python3 -m app.library search curiosity fire

python3 scripts/ring.py kill 7404   # crash a node, then search again
python3 -m app.library search curiosity fire

python3 scripts/ring.py down
```

Each process can also be started by hand:

```sh
python3 -m chord.node --port 7400                         # a single node creates a ring
python3 -m chord.node --port 7401 --join 127.0.0.1:7400   # another node joins it

python3 -m tools.viz                                       # the ring in a browser: http://localhost:8080/
```
