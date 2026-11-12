"""python3 -m app.library [--node HOST:PORT] index FILE | search TERM ... | show DOC_ID"""

import argparse
import sys
import time
from pathlib import Path

from app.book import doc_id, paragraphs, terms
from chord.cli import _address
from chord.client import Client
from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT
from chord.core.ids import chord_hash
from chord.core.wire import CallFailed, RemoteError

DOWNLOAD = "curl -fL --create-dirs -o run/frankenstein.txt https://www.gutenberg.org/cache/epub/84/pg84.txt"
PROGRESS_EVERY = 50
PREVIEW_CHARS = 100


def _cmd_index(client, args) -> int:
    path = Path(args.file)
    if not path.is_file():
        print(f"{path} not found. Download the book first:\n  {DOWNLOAD}", file=sys.stderr)
        return 2
    book = paragraphs(path.read_text(encoding="utf-8-sig"))
    began = time.monotonic()
    all_terms = set()
    adds = 0
    for done, paragraph in enumerate(book, start=1):
        key_id = doc_id(paragraph["text"])
        client.put(f"doc:{key_id}", paragraph)
        for term in sorted(terms(paragraph["text"])):
            client.add(f"kw:{term}", key_id)
            all_terms.add(term)
            adds += 1
        if done % PROGRESS_EVERY == 0 or done == len(book):
            print(f"{done}/{len(book)} paragraphs, {adds} adds, {time.monotonic() - began:.0f} s", flush=True)
    print(f"indexed {len(book)} doc: keys and {len(all_terms)} kw: keys "
          f"with {adds} ADD calls in {time.monotonic() - began:.0f} s")
    return 0


def _term_list(client, term: str) -> set[str]:
    key = f"kw:{term}"
    successors, path = client.lookup(key)
    reply = client.get(key)
    found = reply["value"] if reply["found"] else []
    print(f"{key}  id={chord_hash(key)}  owner=n{successors[0].id}  path: {' -> '.join(map(str, path))}")
    print(f"  n{reply['node']['id']} answered: {len(found)} passages")
    return set(found)


def _cmd_search(client, args) -> int:
    wanted = sorted(set().union(*(terms(word) for word in args.terms)))
    if not wanted:
        print("no searchable terms (stop words or words shorter than 3 letters)")
        return 0
    results = set.intersection(*(_term_list(client, term) for term in wanted))
    print()
    if not results:
        print("no results")
        return 0
    for key_id in sorted(results):
        doc = client.get(f"doc:{key_id}")["value"]
        print(f"{key_id}  {doc['section']}, paragraph {doc['paragraph']}")
        print(f"  {doc['text'][:PREVIEW_CHARS]}...")
    print(f"\n{len(results)} results; show one with: python3 -m app.library show DOC_ID")
    return 0


def _cmd_show(client, args) -> int:
    reply = client.get(f"doc:{args.doc_id}")
    if not reply["found"]:
        print(f"doc:{args.doc_id} not found")
        return 1
    doc = reply["value"]
    print(f"{doc['section']}, paragraph {doc['paragraph']}\n\n{doc['text']}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="app.library")
    parser.add_argument("--node", type=_address, action="append",
                        help=f"bootstrap HOST:PORT, repeatable (default {DEFAULT_HOST}:{DEFAULT_PORT})")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("index").add_argument("file")
    sub.add_parser("search").add_argument("terms", nargs="+")
    sub.add_parser("show").add_argument("doc_id")
    args = parser.parse_args(argv)
    client = Client(args.node or [(DEFAULT_HOST, DEFAULT_PORT)])

    commands = {"index": _cmd_index, "search": _cmd_search, "show": _cmd_show}
    try:
        return commands[args.cmd](client, args)
    except RemoteError as exc:
        print(f"error: {exc}", file=sys.stderr)
    except CallFailed as exc:
        print(f"unavailable: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
