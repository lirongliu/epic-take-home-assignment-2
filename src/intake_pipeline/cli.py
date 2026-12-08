"""Assignment command interface."""

import argparse
import asyncio
import json
import subprocess
import sys
from pathlib import Path

from intake_pipeline.corpus.generator import generate, verify


def corpus_size(value: str) -> int:
    size = int(value)
    if not 50 <= size <= 500:
        raise argparse.ArgumentTypeError("size must be between 50 and 500")
    return size


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("value must be positive")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Content intake pipeline")
    commands = parser.add_subparsers(dest="command", required=True)

    corpus = commands.add_parser("corpus", help="Generate or verify a deterministic corpus")
    corpus.add_argument("--seed", type=int)
    corpus.add_argument("--size", type=corpus_size)
    corpus.add_argument("--tenant")
    corpus.add_argument("--out", required=True)
    corpus.add_argument("--force", action="store_true")
    corpus.add_argument(
        "--verify",
        action="store_true",
        help="Re-derive from the manifest in --out and compare every file",
    )

    stub = commands.add_parser("stub", help="Run the annotation stub in the foreground")
    stub.add_argument("--port", type=positive_int, default=8080)
    for command in ("up", "reset"):
        child = commands.add_parser(command, help=f"{command.capitalize()} the local environment")
        child.add_argument("--workers", type=positive_int, default=4)
    commands.add_parser("down", help="Tear down the local environment")
    commands.add_parser("setup", help="Download and build container images before offline use")

    submit = commands.add_parser("submit", help="Submit a corpus")
    submit.add_argument("--corpus", required=True)
    submit.add_argument("--tenant", required=True)
    status = commands.add_parser("status", help="Query run status as JSON")
    status.add_argument("--run", required=True)
    item = commands.add_parser("item", help="Query one tenant-scoped item as JSON")
    item.add_argument("--tenant", required=True)
    item.add_argument("--id", required=True)
    items = commands.add_parser("items", help="Query tenant-scoped run items as JSON")
    items.add_argument("--tenant", required=True)
    items.add_argument("--run", required=True)
    items.add_argument("--state")
    kill = commands.add_parser("kill-worker", help="Kill exactly one worker without replacement")
    kill.add_argument("--index", type=int)
    commands.add_parser("scenario", help="Run the paired M2 control and fault scenario")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "corpus" and not args.verify:
        missing = [name for name in ("seed", "size", "tenant") if getattr(args, name) is None]
        if missing:
            parser.error("corpus generation requires " + ", ".join("--" + n for n in missing))
    if args.command == "corpus":
        if args.verify and (
            args.force
            or any(getattr(args, name) is not None for name in ("seed", "size", "tenant"))
        ):
            parser.error(
                "--verify uses only --out; generation arguments are read from the manifest"
            )
        try:
            if args.verify:
                result = verify(Path(args.out))
            else:
                result = generate(Path(args.out), args.seed, args.size, args.tenant, args.force)
        except (OSError, ValueError) as error:
            print(
                json.dumps({"error": {"code": "corpus_error", "message": str(error)}}),
                file=sys.stderr,
            )
            return 1
        print(json.dumps(result))
        return 0 if result.get("verified", True) else 1
    if args.command == "stub":
        from intake_pipeline.stub.app import run

        if args.port > 65535:
            parser.error("port must be between 1 and 65535")
        try:
            run(args.port)
        except ValueError as error:
            parser.error(str(error))
        return 0
    if args.command in {
        "setup",
        "up",
        "down",
        "reset",
        "submit",
        "status",
        "item",
        "items",
        "kill-worker",
        "scenario",
    }:
        import psycopg

        from intake_pipeline.service import api, environment

        try:
            if args.command == "kill-worker":
                result = environment.kill_worker(args.index)
            elif args.command == "scenario":
                from intake_pipeline.evaluation.scenario import run

                result = asyncio.run(run())
            elif args.command == "setup":
                result = environment.setup()
            elif args.command in {"up", "down", "reset"}:
                if args.command in {"down", "reset"}:
                    result = environment.down()
                if args.command in {"up", "reset"}:
                    result = environment.up(args.workers)
            elif args.command == "submit":
                result = asyncio.run(api.submit(Path(args.corpus), args.tenant))
            elif args.command == "status":
                result = asyncio.run(api.status(args.run))
            elif args.command == "item":
                result = asyncio.run(api.item(args.tenant, args.id))
            else:
                result = asyncio.run(api.items(args.tenant, args.run, args.state))
        except api.NotFound:
            print(
                json.dumps({"error": {"code": "not_found", "message": "Not found"}}),
                file=sys.stderr,
            )
            return 1
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            psycopg.Error,
            subprocess.CalledProcessError,
        ) as exc:
            print(
                json.dumps({"error": {"code": "operation_failed", "message": str(exc)}}),
                file=sys.stderr,
            )
            return 1
        print(json.dumps(result, default=str))
        return 1 if args.command == "scenario" and not result["passed"] else 0
    parser.error("Unsupported command")


if __name__ == "__main__":
    raise SystemExit(main())
