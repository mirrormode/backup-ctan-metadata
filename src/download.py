import argparse
import asyncio
import json
import logging
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import requests

BASE_URL = "https://www.ctan.org/json/3.0/pkg/"
HEADERS = {
    "User-Agent": "CTAN-Metadata-Indexer/1.0",
    "Accept": "application/json",
}
logger = logging.getLogger("ctan")


@dataclass
class Context:
    output: Path
    timeout: float
    retries: int
    min_delay: float
    max_delay: float

    semaphore: asyncio.Semaphore
    locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    completed: dict[str, set[str]] = field(default_factory=dict)

    success: int = 0
    skipped: int = 0
    failed: int = 0


def get_group(name: str) -> str:
    return name[0].lower() if name else "_"


def random_sleep(info: str, attempt: int):
    delay = min(2**attempt + random.uniform(0, 2), 60)
    logger.warning("%s: retrying in %.1fs", info, delay)
    time.sleep(delay)


def download(pkg_id: str, timeout: float, retries: int) -> str | None:
    url = f"{BASE_URL}{pkg_id}"
    with requests.Session() as session:
        session.headers.update(HEADERS)
        for attempt in range(retries + 1):
            response = None
            try:
                response = session.get(url, timeout=timeout)
                if response.status_code == 404:
                    logger.warning("Not found: %s", pkg_id)
                    return None

                response.raise_for_status()
                return response.text

            except PermissionError:
                raise

            except requests.RequestException as exc:
                if attempt == retries:
                    logger.error("%s: %s", pkg_id, exc)
                    return None
                random_sleep(pkg_id, attempt)
            finally:
                if response is not None:
                    response.close()

    return None


def read_data(data_file: Path, encoding="utf-8") -> list[dict[str, Any]]:
    packages = []
    if data_file.suffix == ".json":
        packages = json.loads(data_file.read_text(encoding=encoding))
    elif data_file.suffix == ".jsonl":
        with open(data_file, encoding=encoding) as file:
            packages = [json.loads(line) for line in file]
    return packages


def load_completed(output: Path, key: str = "id", encoding="utf-8") -> dict[str, set[str]]:
    completed: dict[str, set[str]] = {}
    for path in output.glob("*.jsonl"):
        group = path.stem
        id_list = set()
        with path.open(encoding=encoding) as file:
            for line in file:
                try:
                    item = json.loads(line)
                    package_id = item.get(key)
                    if isinstance(package_id, str) and package_id:
                        id_list.add(package_id)
                except json.JSONDecodeError:
                    continue

        completed[group] = id_list
    return completed


def merge_completed(data_dir: Path, output: Path, key: str = "id", encoding="utf-8") -> None:
    logger.info(f"Merge {data_dir} jsonl -> {output}")
    for path in data_dir.glob("*.jsonl"):
        save_file = output / path.name
        data = {}
        if save_file.exists():
            with save_file.open(encoding=encoding) as file:
                for line in file:
                    entry = json.loads(line)
                    data[entry[key]] = line
        count = len(data)

        with path.open(encoding=encoding) as file:
            for line in file:
                entry = json.loads(line)
                data[entry[key]] = line

        logger.info(f"Update {path.name}: {count} -> {len(data)}")
        items = sorted(data.items(), key=lambda x: x[0])
        with save_file.open("w", encoding=encoding) as fw:
            for _, item in items:
                fw.write(item)


async def write_package(ctx: Context, group: str, name: str, data: str, encoding="utf-8") -> None:
    lock = ctx.locks.setdefault(group, asyncio.Lock())
    async with lock:
        path = ctx.output / f"{group}.jsonl"
        with path.open("a", encoding=encoding) as file:
            file.write(data.rstrip("\r\n") + "\n")
            file.flush()
        ctx.completed.setdefault(group, set()).add(name)


async def process_package(ctx: Context, name: str, index: int, total: int) -> None:
    group = get_group(name)

    if name in ctx.completed.get(group, set()):
        ctx.skipped += 1
        return

    async with ctx.semaphore:
        await asyncio.sleep(random.uniform(ctx.min_delay, ctx.max_delay))

        try:
            data = await asyncio.to_thread(download, name, ctx.timeout, ctx.retries)
            if data is None:
                ctx.failed += 1
                return

            await write_package(ctx, group, name, data)
            ctx.success += 1
            if index % 17 == 1:
                logger.info("[%d/%d] %s -> %s.jsonl", index, total, name, group)

        except Exception:
            ctx.failed += 1
            logger.exception("Failed: %s", name)


async def main(args: argparse.Namespace) -> None:
    output = args.output
    temp_dir = args.temp
    limit = args.limit
    data_file = args.input

    output.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    if not data_file.exists():
        logger.warning("No file = %s", data_file)
        return

    packages = read_data(data_file)
    logger.info("Total packages = %d", len(packages))

    completed = load_completed(output, key="id")
    logger.info("completed (groups / packages) = %d / %d", len(completed), sum(len(v) for v in completed.values()))

    pkg_id_list = [item["key"] for item in packages if item.get("key")]
    pkg_id_list = list(dict.fromkeys(pkg_id_list))
    completed_pkg_id = {p for v in completed.values() for p in v}
    todo_pkg_id_list = [p for p in pkg_id_list if p not in completed_pkg_id]
    logger.info("packages (total / todo) = %d / %d", len(pkg_id_list), len(todo_pkg_id_list))

    if args.refresh:
        logger.info("Add all packages")
        todo_pkg_id_list = list(dict.fromkeys(todo_pkg_id_list + pkg_id_list))
        completed = {}

    if limit > 0:
        todo_pkg_id_list = todo_pkg_id_list[:limit]
    if not todo_pkg_id_list:
        logger.info("No more new packages")
        return
    logger.info(f"Query packages = {len(todo_pkg_id_list)}")

    ctx = Context(
        output=temp_dir,
        timeout=args.timeout,
        retries=args.retries,
        min_delay=args.min_delay,
        max_delay=args.max_delay,
        semaphore=asyncio.Semaphore(args.concurrency),
        completed=completed,
    )

    tasks = [process_package(ctx, name, index, len(todo_pkg_id_list)) for index, name in enumerate(todo_pkg_id_list, 1)]
    await asyncio.gather(*tasks)
    logger.info("Finished: success=%d skipped=%d failed=%d", ctx.success, ctx.skipped, ctx.failed)

    merge_completed(temp_dir, output)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download CTAN metadata")
    parser.add_argument("-i", "--input", type=Path, default=Path("packages.json"))
    parser.add_argument("-o", "--output", type=Path, default=Path("packages"))
    parser.add_argument("--temp", type=Path, default=Path("temp"))
    parser.add_argument("--min-delay", type=float, default=1.0)
    parser.add_argument("--max-delay", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("-c", "--concurrency", type=int, default=5)
    parser.add_argument("--refresh", action="store_true")

    args = parser.parse_args()
    return args


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    asyncio.run(main(parse_args()))
