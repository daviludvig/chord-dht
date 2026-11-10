# Demo script

The demo is a video, recorded after #6 to #12 are merged and played
during the talk. Each step below points to the frame of `docs/slides/slides.tex` that
explains it, and the video shows the step's number as a caption, so the audience
can connect what is on the screen to what the talk has just explained.

## Steps

| Step | On screen | Frame |
| ---- | --------- | ----- |
| 1 | The ring starts, `cli ring`, `JOIN` lines; the visualizer draws it | Hashing, Entrada |
| 2 | The book is indexed, with `replicas=3` | Nossa replicação |
| 3 | A lookup from node 1 shows the path `1 → 178 → 233` and owner 250 | Busca |
| 4 | `search curiosity fire` asks nodes 128 and 178 | Aplicação |
| 5 | Node 128 is killed and turns red on the visualizer | Falha, marker 2 |
| 6 | `FAIL` and `SUCC` on node 85; `PRED` and `REPL` on node 178 | Falha, markers 3, 4 and 5 |
| 7 | The same search answers at once, from 178 and 191 | Falha, marker 6 |
| 8 | `get` lists the replica set of `kw:curiosity`, now `{178, 191, 233}` | Falha, marker 5 |

## Commands

```sh
# step 1; the visualizer runs in its own terminal, its page in a window beside this one
python3 scripts/ring.py up 8
python3 -m tools.viz            # then open http://127.0.0.1:8080/?key=kw:curiosity
python3 -m chord.cli ring
grep JOIN run/logs/node-7401.log

# step 2; the recording cuts the wait while the book is indexed
curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
python3 -m app.library index run/frankenstein.txt

# step 3; port 7402 is node 1, the start of the lookup on the slide
python3 -m chord.cli --node 127.0.0.1:7402 lookup kw:dead

# step 4
python3 -m app.library search curiosity fire

# step 5
python3 scripts/ring.py kill 7404

# step 6; node 85 listens on 7407 and node 178 on 7401
grep -E 'FAIL|SUCC' run/logs/node-7407.log
grep -E 'PRED|REPL' run/logs/node-7401.log

# step 7
python3 -m app.library search curiosity fire

# step 8; get asks every replica and prints one row per node (#9)
python3 -m chord.cli get kw:curiosity

python3 scripts/ring.py down
```

Step 3 needs the `--node` flag. The default bootstrap, port 7400, is node 250, so
the path would not start at node 1 and would not match the slide.

Steps 3, 5 and 6 already run in the terminal: the ring, the fingers, the replication and the
crash repair are in (#5 to #8). Steps 1, 7 and 8 need `cli ring` and the
per-replica `get` of #9, steps 2, 4 and 7 the application of #10, and steps 1
and 5 the visualizer of #11, so the
script has not been run end to end. #14 adds the expected output of each step,
from the evidence of #12, and checks them on the machine that records the video.
