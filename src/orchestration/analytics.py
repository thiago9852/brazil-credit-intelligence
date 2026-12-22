"""Executa o gate analítico em um interpretador com dependências fixadas."""

import argparse
import json
from pathlib import Path

from src.orchestration.local import resolve_gold
from src.orchestration.selection import Selection


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=("scr", "sgs"))
    parser.add_argument("data", type=Path)
    parser.add_argument("state", type=Path)
    parser.add_argument("snapshot")
    parser.add_argument("silver", nargs="?")
    parser.add_argument("--selection")
    args = parser.parse_args()
    selection = None
    if args.selection:
        selection = Selection.from_list(json.loads(args.selection))
    print(json.dumps(resolve_gold(args.source, args.data, args.state, args.snapshot, args.silver, selection=selection)))


if __name__ == "__main__":
    main()
