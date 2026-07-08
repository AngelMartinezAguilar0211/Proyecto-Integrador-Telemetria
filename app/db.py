import os
import sqlite3
import threading
import duckdb

class DatabaseManager:
    _duckdb_conn = None
    _duckdb_lock = threading.Lock()

    @classmethod
    def get_sqlite_path(cls) -> str:
        return os.getenv(
            "SQLITE_DB_PATH", 
            "/home/angel/PythonTich/tareas/ProyectoIntegrador/data/sessions.db"
        )

    @classmethod
    def get_duckdb_path(cls) -> str:
        return os.getenv(
            "DUCKDB_DB_PATH", 
            "/home/angel/PythonTich/tareas/ProyectoIntegrador/data/telemetry.db"
        )

    @classmethod
    def get_sqlite_conn(cls):
        """
        Returns a new configured SQLite connection.
        Using a connection-per-request pattern for thread-safety.
        """
        path = cls.get_sqlite_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        # Enable WAL mode and performance settings
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    @classmethod
    def get_duckdb_conn(cls):
        """
        Returns the shared DuckDB connection using double-checked locking.
        """
        if cls._duckdb_conn is None:
            with cls._duckdb_lock:
                if cls._duckdb_conn is None:
                    path = cls.get_duckdb_path()
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    # Connect to DuckDB on disk
                    cls._duckdb_conn = duckdb.connect(path, read_only=False)
        return cls._duckdb_conn

    @classmethod
    def get_duckdb_cursor(cls):
        """
        Returns a cloned cursor from the shared DuckDB connection to ensure thread-safety.
        """
        conn = cls.get_duckdb_conn()
        return conn.cursor()

    @classmethod
    def close_all(cls):
        """
        Closes connection pools/connections.
        """
        with cls._duckdb_lock:
            if cls._duckdb_conn is not None:
                try:
                    cls._duckdb_conn.close()
                except Exception:
                    pass
                cls._duckdb_conn = None
