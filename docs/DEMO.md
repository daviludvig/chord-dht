# Demo script

The demo is a video, recorded after #6 to #12 are merged and played
during the talk. Each step below points to the frame of `docs/slides/slides.tex` that
explains it, and the video shows the step's number as a caption, so the audience
can connect what is on the screen to what the talk has just explained.

## Steps

| Step | On screen | Frame |
| ---- | --------- | ----- |
| 1 | The ring starts; `cli ring` lists each node's predecessor and fingers, and the visualizer draws it | Hashing, O que é a finger table |
| 2 | The book is indexed: 708 paragraphs, 6,785 terms, 30,737 `ADD` calls in about a minute | Aplicação |
| 3 | `search curiosity fire`, entering at node 233: `kw:curiosity` through `233 → 41 → 85` to node 128, `kw:fire` on node 178, 3 passages; the visualizer marks 128, 178 and 191 | O cenário, Aplicação |
| 4 | Node 128 is killed and turns red; `FAIL` and `SUCC` on node 85, `PRED` and `REPL` on node 178 | Quando o dono falha, markers 2 to 5 |
| 5 | The same search answers at once; `get kw:curiosity` lists 178, 191 and 233 | Quando o dono falha, marker 6 |

The lookup of `kw:dead`, a node that joins and the state of each node are left to
the slides; the video keeps to what only a running ring can show.

## Commands

```sh
# step 1; the visualizer runs in its own terminal, its page in a window beside this one
python3 scripts/ring.py up 8
python3 -m tools.viz            # then open http://127.0.0.1:8080/
python3 -m chord.cli --node 127.0.0.1:7400 ring

# step 2; the recording cuts the wait while the book is indexed
curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt
python3 -m app.library --node 127.0.0.1:7400 index run/frankenstein.txt

# step 3; port 7403 is node 233, the entry of the scenario on the slides
python3 -m app.library --node 127.0.0.1:7403 search curiosity fire

# step 4; node 85 listens on 7407 and node 178 on 7401
python3 scripts/ring.py kill 7404
grep -E 'FAIL|SUCC' run/logs/node-7407.log | tail -3
grep -E 'PRED|REPL' run/logs/node-7401.log | tail -3

# step 5
python3 -m app.library --node 127.0.0.1:7403 search curiosity fire
python3 -m chord.cli --node 127.0.0.1:7403 get kw:curiosity

python3 scripts/ring.py down
```

Every step has run once end to end, on a fresh ring, with the output the frames
expect: `search curiosity fire` finds 14 and 19 passages and 3 in both, and after
the kill `get kw:curiosity` lists 178, 191 and 233. #14 adds the expected output
of each step and checks them again on the machine that records the video.
