"""Durable module records; a write transaction holds its snapshot through validation.

A request may touch several modules (water quality, pollution source, nutrient,
assessment...).  ``snapshot()`` pins all of them to one SQLite read transaction so
the numbers reported for one reconciliation round always belong to the same batch;
without it every ``rows()`` call opens its own connection and a concurrent write can
land between two of them.
"""

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import sqlite3

from app.seed import SEED_ROWS


class Store:
    def __init__(self):
        self.path = Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # (db, module, records) while inside edit(); (db, None, None, dirty, cache)
        # inside snapshot(). `dirty` holds modules whose records were already
        # rewritten in this transaction, so a later rows() sees the new batch.
        self.active = ContextVar("workbench_transaction", default=None)
        self.init_db()

    def init_db(self):
        """建表并灌入示例数据；测试可在切换 db 路径后重新调用。"""
        with closing(self.connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS scope_checks "
                "(check_id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [
                    (name, json.dumps(rows, ensure_ascii=False))
                    for name, rows in SEED_ROWS.items()
                ],
            )

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    @contextmanager
    def edit(self, module):
        active = self.active.get()
        if active is not None and active[1] is None:
            # 在 snapshot() 事务里：就地改快照批次，提交交给最外层。
            db, _, _, dirty, cache = active
            records = dirty.get(module)
            if records is None:
                records = cache.get(module)
                if records is None:
                    records = self.read(db, module)
                    cache[module] = records
            token = self.active.set((db, module, records, dirty, cache))
            try:
                yield
                dirty[module] = records
                db.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(records, ensure_ascii=False), module),
                )
            finally:
                self.active.reset(token)
            return
        if active is not None:
            # 已在另一个 edit() 里：复用同一连接，提交交给最外层。
            db, current, records = active
            if current == module and records is not None:
                yield
                return
        with closing(self.connect()) as db, db:
            if active is None:
                db.execute("BEGIN IMMEDIATE")
            records = self.read(db, module) if active is None or active[1] != module else active[2]
            token = self.active.set((db, module, records))
            try:
                yield
                db.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(records, ensure_ascii=False), module),
                )
            finally:
                self.active.reset(token)

    @contextmanager
    def snapshot(self):
        """Pin every module read/write in this context to one consistent batch.

        ``BEGIN IMMEDIATE`` takes the write lock once, so all SELECTs in the
        request see the same batch and the scope-check record is committed in the
        same transaction. Nested snapshots / edits reuse the outer transaction.
        """
        active = self.active.get()
        if active is not None:
            yield active
            return
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            token = self.active.set((db, None, None, {}, {}))
            try:
                yield (db, None, None, {}, {})
            finally:
                self.active.reset(token)

    def active_db(self):
        """The connection of the current write/snapshot context, if any."""
        active = self.active.get()
        return active[0] if active else None

    @staticmethod
    def read(db, module):
        row = db.execute(
            "SELECT records FROM modules WHERE name=?", (module,)
        ).fetchone()
        return json.loads(row[0]) if row else []

    @staticmethod
    def read_checks(db) -> list[dict]:
        rows = []
        for encoded in db.execute("SELECT payload FROM scope_checks ORDER BY check_id"):
            rows.append(json.loads(encoded[0]))
        return rows

    def scope_checks(self) -> list[dict]:
        db = self.active_db()
        if db is not None:
            return self.read_checks(db)
        with closing(self.connect()) as own:
            return self.read_checks(own)

    def scope_check(self, check_id: str) -> dict | None:
        wanted = str(check_id or "").strip()
        if not wanted:
            return None
        return next(
            (c for c in self.scope_checks()
             if c.get("check_id") == wanted or str(c.get("id")) == wanted),
            None,
        )

    def save_scope_check(self, record: dict) -> None:
        db = self.active_db()
        if db is not None:
            db.execute(
                "INSERT INTO scope_checks VALUES (?,?) "
                "ON CONFLICT(check_id) DO UPDATE SET payload=excluded.payload",
                (record["check_id"], json.dumps(record, ensure_ascii=False)),
            )
            return
        with closing(self.connect()) as own, own:
            own.execute("BEGIN IMMEDIATE")
            own.execute(
                "INSERT INTO scope_checks VALUES (?,?) "
                "ON CONFLICT(check_id) DO UPDATE SET payload=excluded.payload",
                (record["check_id"], json.dumps(record, ensure_ascii=False)),
            )

    def module_names(self):
        return sorted(SEED_ROWS)

    def rows(self, module):
        active = self.active.get()
        if active:
            db, current, records, dirty, cache = active
            if module == current and records is not None:
                return records
            if module in dirty:
                return dirty[module]
            if module not in cache:
                cache[module] = self.read(db, module)
            return cache[module]
        with closing(self.connect()) as db:
            return self.read(db, module)

    def find(self, module, entry_id):
        return next((row for row in self.rows(module) if row["id"] == entry_id), None)

    def overview(self):
        with closing(self.connect()) as db:
            modules = []
            for key, encoded in db.execute(
                "SELECT name, records FROM modules ORDER BY name"
            ):
                rows = json.loads(encoded)
                modules.append(
                    dict(
                        name=key,
                        created=len(rows),
                        pending=sum(bool(r.get("pending")) for r in rows),
                        abnormal=sum(bool(r.get("abnormal")) for r in rows),
                    )
                )
        cards = [{"label": "业务模块", "value": len(modules)}]
        for field, label in [
            ("created", "记录总数"),
            ("pending", "待处理"),
            ("abnormal", "异常量"),
        ]:
            cards.append({"label": label, "value": sum(row[field] for row in modules)})
        return {"cards": cards, "modules": modules}


store = Store()
