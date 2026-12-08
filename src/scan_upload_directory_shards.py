"""Store local scans in bounded hourly directory shards."""
import argparse
import fcntl
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile


def store(root, scan, moment, capacity):
    """Stage input bytes and atomically reserve a visible path for the scan."""
    if not re.fullmatch(r"[a-zA-Z0-9_-]+\.scan", scan.name) or moment.utcoffset() is None or capacity < 1:
        raise ValueError("expected an ID.scan, offset timestamp and positive capacity")
    hour = root / moment.astimezone(timezone.utc).strftime("%Y%m%dT%H")
    hour.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=hour, delete=False) as staged:
        temp = Path(staged.name)
        try:
            with scan.open("rb") as source:
                shutil.copyfileobj(source, staged)
            staged.close()
            with (hour / ".lock").open("a+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                lock.seek(0)
                value = lock.read()
                if value and int(value) != capacity:
                    raise ValueError("hour already uses a different capacity")
                if not value:
                    lock.write(str(capacity))
                    lock.flush()
                if any(hour.glob("*/" + scan.name)):
                    raise ValueError(f"duplicate scan: {scan.name}")
                chunks = [int(path.name) for path in hour.iterdir()
                          if path.is_dir() and path.name.isascii() and path.name.isdecimal()]
                number = max(chunks, default=0)
                shard = hour / str(number)
                if shard.exists() and sum(1 for _ in shard.glob("*.scan")) >= capacity:
                    shard = hour / str(number + 1)
                shard.mkdir(exist_ok=True)
                target = shard / scan.name
                temp.replace(target)
                return target.relative_to(root).as_posix()
        finally:
            temp.unlink(missing_ok=True)


def main():
    """Receive one local scan and print its normalized output path."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("scan", type=Path)
    parser.add_argument("received", type=datetime.fromisoformat)
    parser.add_argument("--capacity", type=int, default=100)
    args = parser.parse_args()
    try:
        print(json.dumps({"path": store(args.root, args.scan, args.received, args.capacity)}))
    except (OSError, ValueError) as error:
        parser.exit(2, f"{error}\n")
    return 0
