

import sqlite3
import threading
import json


class Storage:
    def __init__(self, db_path="eventflow.db"):
        # ek hi connection, multiple threads use karenge -> lock se safe banate hain
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS topics (
                    name            TEXT PRIMARY KEY,
                    num_partitions  INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS messages (
                    topic       TEXT    NOT NULL,
                    partition   INTEGER NOT NULL,
                    offset      INTEGER NOT NULL,
                    message_id  TEXT    NOT NULL,
                    key         TEXT,
                    value       TEXT    NOT NULL,
                    timestamp   REAL    NOT NULL,
                    PRIMARY KEY (topic, partition, offset)
                );
                CREATE TABLE IF NOT EXISTS offsets (
                    topic            TEXT    NOT NULL,
                    consumer_group   TEXT    NOT NULL,
                    partition        INTEGER NOT NULL,
                    committed_offset INTEGER NOT NULL,
                    PRIMARY KEY (topic, consumer_group, partition)
                );
                """
            )
            self._conn.commit()

    # ---------------- TOPICS ----------------
    def create_topic(self, name, num_partitions):
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO topics (name, num_partitions) VALUES (?, ?)",
                (name, num_partitions),
            )
            self._conn.commit()

    def get_num_partitions(self, topic):
        with self._lock:
            row = self._conn.execute(
                "SELECT num_partitions FROM topics WHERE name = ?", (topic,)
            ).fetchone()
            return row["num_partitions"] if row else None

    # ---------------- MESSAGES ----------------
    def append(self, topic, partition, message_id, key, value, timestamp):
        """Message ko partition ke log mein add karo. Offset auto-assign (0,1,2...)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(offset) AS m FROM messages WHERE topic=? AND partition=?",
                (topic, partition),
            ).fetchone()
            next_offset = 0 if row["m"] is None else row["m"] + 1
            self._conn.execute(
                "INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
                (topic, partition, next_offset, message_id, key,
                 json.dumps(value), timestamp),
            )
            self._conn.commit()
            return next_offset

    def read(self, topic, partition, after_offset, limit=5):
        """committed offset ke baad ke messages padho (PULL model)."""
        with self._lock:
            return self._conn.execute(
                """SELECT * FROM messages
                   WHERE topic=? AND partition=? AND offset > ?
                   ORDER BY offset ASC LIMIT ?""",
                (topic, partition, after_offset, limit),
            ).fetchall()

    def count_messages(self, topic):
        with self._lock:
            return self._conn.execute(
                "SELECT COUNT(*) AS c FROM messages WHERE topic=?", (topic,)
            ).fetchone()["c"]

    # ---------------- OFFSETS ----------------
    def get_committed_offset(self, topic, group, partition):
        with self._lock:
            row = self._conn.execute(
                """SELECT committed_offset FROM offsets
                   WHERE topic=? AND consumer_group=? AND partition=?""",
                (topic, group, partition),
            ).fetchone()
            return row["committed_offset"] if row else -1   # -1 = abhi tak kuch nahi padha

    def commit_offset(self, topic, group, partition, offset):
        with self._lock:
            self._conn.execute(
                """INSERT INTO offsets VALUES (?,?,?,?)
                   ON CONFLICT(topic, consumer_group, partition)
                   DO UPDATE SET committed_offset = excluded.committed_offset""",
                (topic, group, partition, offset),
            )
            self._conn.commit()

    def close(self):
        with self._lock:
            self._conn.close()
