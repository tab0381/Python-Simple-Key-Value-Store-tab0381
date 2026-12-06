import json
import math
import shlex
import sys
import time
from pathlib import Path


class Store:
    def __init__(self, filename="data.db"):
        self.filename = Path(filename)
        self.data = []
        self.transaction = None
        if self.filename.exists():
            with self.filename.open(encoding="utf-8") as log:
                for line in log:
                    try:
                        self.apply_event(self.data, json.loads(line))
                    except (ValueError, TypeError, IndexError):
                        break

    @staticmethod
    def find(data, key):
        for entry in data:
            if entry[0] == key:
                return entry
        return None

    def view(self):
        return self.transaction[0] if self.transaction is not None else self.data

    def entry(self, key):
        data = self.view()
        entry = self.find(data, key)
        if entry is not None and entry[3] is not None and entry[3] <= time.time():
            data.remove(entry)
            return None
        return entry

    @staticmethod
    def apply(data, op):
        action = op[0]
        key = op[1] if len(op) > 1 else None
        entry = Store.find(data, key) if key is not None else None

        if action == "SET":
            if entry is not None:
                data.remove(entry)
            data.append([key, "string", op[2], None])
        elif action == "DEL":
            if entry is not None:
                data.remove(entry)
        elif action == "EXPIRE_AT":
            if entry is not None:
                entry[3] = op[2]
        elif action == "HSET":
            if entry is None:
                entry = [key, "hash", [], None]
                data.append(entry)
            if entry[1] == "hash":
                field = op[2]
                for pair in entry[2]:
                    if pair[0] == field:
                        pair[1] = op[3]
                        break
                else:
                    entry[2].append([field, op[3]])
        elif action in ("LPUSH", "RPUSH"):
            if entry is None:
                entry = [key, "list", [], None]
                data.append(entry)
            if entry[1] == "list":
                if action == "LPUSH":
                    entry[2].insert(0, op[2])
                else:
                    entry[2].append(op[2])
        elif action == "LPOP":
            if entry is not None and entry[1] == "list" and entry[2]:
                entry[2].pop(0)
        elif action == "FLUSHDB":
            data.clear()

    @staticmethod
    def apply_event(data, event):
        if event[0] == "BATCH":
            for op in event[1]:
                Store.apply(data, op)
        else:
            Store.apply(data, event)

    def append(self, event):
        with self.filename.open("a", encoding="utf-8") as log:
            log.write(json.dumps(event, separators=(",", ":"), ensure_ascii=False) + "\n")
            log.flush()
            import os
            os.fsync(log.fileno())

    def write(self, ops):
        if self.transaction is not None:
            self.transaction[1].extend(ops)
            for op in ops:
                self.apply(self.transaction[0], op)
            return
        event = ops[0] if len(ops) == 1 else ["BATCH", ops]
        self.append(event)
        self.apply_event(self.data, event)

    def begin(self):
        if self.transaction is not None:
            raise ValueError("transaction already active")
        self.transaction = [json.loads(json.dumps(self.data)), []]

    def commit(self):
        if self.transaction is None:
            raise ValueError("no active transaction")
        working, ops = self.transaction
        event = ["BATCH", ops]
        self.append(event)
        self.data = working
        self.transaction = None

    def abort(self):
        if self.transaction is None:
            raise ValueError("no active transaction")
        self.transaction = None


def bounds(start, stop, length):
    start = max(0, start + length if start < 0 else start)
    stop = stop + length if stop < 0 else stop
    return min(start, length), min(stop, length - 1)


def execute(store, args):
    if not args:
        return []
    cmd = args[0].upper()
    a = args[1:]

    if cmd == "SET" and len(a) >= 2:
        store.write([["SET", a[0], " ".join(a[1:])]])
        return ["OK"]
    if cmd == "GET" and len(a) == 1:
        entry = store.entry(a[0])
        if entry is None:
            return [""]
        if entry[1] != "string":
            return ["ERR wrong value type"]
        return [entry[2]]
    if cmd == "DEL" and a:
        count = 0
        for key in a:
            if store.entry(key) is not None:
                count += 1
                store.write([["DEL", key]])
        return [str(count)]
    if cmd == "EXISTS" and a:
        return [str(sum(store.entry(key) is not None for key in a))]
    if cmd == "MSET" and len(a) >= 2 and len(a) % 2 == 0:
        store.write([["SET", a[i], a[i + 1]] for i in range(0, len(a), 2)])
        return ["OK"]
    if cmd == "MGET" and a:
        result = []
        for key in a:
            entry = store.entry(key)
            result.append(entry[2] if entry is not None and entry[1] == "string" else "nil")
        return result
    if cmd == "EXPIRE" and len(a) == 2:
        entry = store.entry(a[0])
        if entry is None:
            return ["0"]
        deadline = time.time() + float(a[1])
        store.write([["EXPIRE_AT", a[0], deadline]])
        return ["1"]
    if cmd == "TTL" and len(a) == 1:
        entry = store.entry(a[0])
        if entry is None:
            return ["-2"]
        if entry[3] is None:
            return ["-1"]
        return [str(max(0, math.ceil(entry[3] - time.time())))]
    if cmd == "RANGE" and len(a) == 2:
        keys = []
        for entry in store.view()[:]:
            if store.entry(entry[0]) is not None:
                key = entry[0]
                if (not a[0] or key >= a[0]) and (not a[1] or key <= a[1]):
                    keys.append(key)
        return sorted(keys) + ["END"]
    if cmd == "BEGIN" and not a:
        store.begin()
        return ["OK"]
    if cmd == "COMMIT" and not a:
        store.commit()
        return ["OK"]
    if cmd == "ABORT" and not a:
        store.abort()
        return ["OK"]
    if cmd == "HSET" and len(a) >= 3:
        entry = store.entry(a[0])
        if entry is not None and entry[1] != "hash":
            return ["ERR wrong value type"]
        store.write([["HSET", a[0], a[1], " ".join(a[2:])]])
        return ["1"]
    if cmd == "HGET" and len(a) == 2:
        entry = store.entry(a[0])
        if entry is None or entry[1] != "hash":
            return [""]
        for pair in entry[2]:
            if pair[0] == a[1]:
                return [pair[1]]
        return [""]
    if cmd == "HGETALL" and len(a) == 1:
        entry = store.entry(a[0])
        if entry is None or entry[1] != "hash":
            return []
        return [f"{pair[0]} {pair[1]}" for pair in entry[2]]
    if cmd in ("LPUSH", "RPUSH") and len(a) >= 2:
        entry = store.entry(a[0])
        if entry is not None and entry[1] != "list":
            return ["ERR wrong value type"]
        values = a[1:]
        ops = [[cmd, a[0], value] for value in values]
        store.write(ops)
        return [str(len(store.entry(a[0])[2]))]
    if cmd == "LRANGE" and len(a) == 3:
        entry = store.entry(a[0])
        if entry is None or entry[1] != "list":
            return []
        start, stop = bounds(int(a[1]), int(a[2]), len(entry[2]))
        return entry[2][start:stop + 1] if start <= stop else []
    if cmd == "LPOP" and len(a) == 1:
        entry = store.entry(a[0])
        if entry is None or entry[1] != "list" or not entry[2]:
            return [""]
        value = entry[2][0]
        store.write([["LPOP", a[0]]])
        return [value]
    if cmd in ("INCR", "DECR") and len(a) == 1:
        entry = store.entry(a[0])
        try:
            value = int(entry[2]) if entry is not None and entry[1] == "string" else 0
            if entry is not None and entry[1] != "string":
                raise ValueError
        except ValueError:
            return ["ERR value is not an integer"]
        value += 1 if cmd == "INCR" else -1
        store.write([["SET", a[0], str(value)]])
        return [str(value)]
    if cmd == "FLUSHDB" and not a:
        store.write([["FLUSHDB"]])
        return ["OK"]
    return ["ERR invalid command or arguments"]


def main():
    store = Store()
    for line in sys.stdin:
        try:
            args = shlex.split(line)
            if not args:
                continue
            if args[0].upper() == "EXIT":
                if store.transaction is not None:
                    store.abort()
                break
            output = execute(store, args)
        except (ValueError, OSError, IndexError) as error:
            output = [f"ERR {error}"]
        for result in output:
            print(result, flush=True)


if __name__ == "__main__":
    main()
