"""Persistent storage service using SQLite

This module provides database-backed storage with transaction support,
thread safety, and automatic connection management.
"""

import threading
import sqlite3
import contextlib
from typing import Any, Dict, Optional, List, Tuple, TypeVar, Generic
from contextlib import contextmanager
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

T = TypeVar('T')
DB_PATH = "aios.db"

class DatabaseError(Exception):
    """Base exception for database-related errors."""
    pass

class TableAlreadyExistsError(DatabaseError):
    """Raised when a table already exists during initialization."""
    pass

class ConnectionError(DatabaseError):
    """Raised when database connection fails."""
    pass


class StorageService:
    """
    Persistent storage service with SQLite backend.

    Provides:
    - Automatic database initialization
    - Table schema management
    - CRUD operations for resources, events, audit logs, users
    - Transaction support with rollback
    - Thread-safe concurrent access
    - Query filtering and pagination
    """

    _instance: Optional['StorageService'] = None
    _lock = threading.Lock()

    def __new__(cls) -> 'StorageService':
        """Singleton pattern - ensure only one instance exists."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        """Initialize storage service and connect to database."""
        if self._initialized:
            return

        self.conn: Optional[sqlite3.Connection] = None
        self._lock = threading.Lock()
        self._initialized = True
        self._initialize_db()
        logger.info("StorageService connected to persistent database")

    def _initialize_db(self):
        """Initialize database and create required tables if they don't exist."""
        try:
            with self._get_connection() as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS resources (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        name TEXT NOT NULL UNIQUE,
                        data TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        type TEXT
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS events (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        event_type TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        trace_id TEXT,
                        correlation_id TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        is_processed INTEGER DEFAULT 0
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS audit_logs (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        action TEXT NOT NULL,
                        actor TEXT,
                        entity_type TEXT,
                        entity_id TEXT,
                        old_value TEXT,
                        new_value TEXT,
                        status TEXT DEFAULT 'PENDING',
                        error_message TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS users (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        username TEXT NOT NULL UNIQUE,
                        password_hash TEXT NOT NULL,
                        email TEXT,
                        role TEXT DEFAULT 'user',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        last_login TIMESTAMP,
                        is_active INTEGER DEFAULT 1
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS transactions (
                        id TEXT PRIMARY KEY,
                        trace_id TEXT,
                        action TEXT,
                        start_time TIMESTAMP,
                        end_time TIMESTAMP,
                        status TEXT,
                        isolation_level TEXT,
                        error_message TEXT
                    )
                """)

                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)
                """)

                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_audit_logs_action ON audit_logs(action)
                """)

                conn.commit()
                logger.debug("Database initialized with required tables")
        except sqlite3.Error as e:
            logger.error(f"Database initialization failed: {e}")
            raise ConnectionError(f"Failed to initialize database: {e}")

    @contextmanager
    def _get_connection(self) -> sqlite3.Connection:
        """Get a database connection with context manager."""
        conn = sqlite3.connect(DB_PATH, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def insert(self, table: str, data: Dict[str, Any], return_id: bool = True) -> Optional[int]:
        """
        Insert data into a table.

        Args:
            table: Table name (resources, events, audit_logs, users)
            data: Dictionary of column names to values
            return_id: Whether to return the inserted row ID

        Returns:
            Inserted row ID or None

        Raises:
            DatabaseError: If insertion fails
        """
        if not data:
            return None

        columns = ', '.join(data.keys())
        placeholders = ', '.join(['?' for _ in data])
        values = list(data.values())

        query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"

        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, values)
                conn.commit()
                row_id = cursor.lastrowid
                logger.debug(f"Inserted into {table}: ID={row_id}")
                return row_id if return_id else None
        except sqlite3.IntegrityError as e:
            logger.error(f"Integrity error inserting into {table}: {e}")
            if "UNIQUE constraint failed" in str(e):
                raise DatabaseError(f"Record already exists: {e}")
            raise DatabaseError(f"Data validation failed: {e}")
        except sqlite3.Error as e:
            logger.error(f"Database error inserting into {table}: {e}")
            raise DatabaseError(f"Failed to insert: {e}")

    def update(
        self,
        table: str,
        data: Dict[str, Any],
        where: str,
        where_params: Optional[List[Any]] = None
    ) -> int:
        """
        Update records in a table.

        Args:
            table: Table name
            data: Dictionary of column updates
            where: WHERE clause (e.g., "id = ?")
            where_params: WHERE clause parameters

        Returns:
            Number of rows affected

        Raises:
            DatabaseError: If update fails
        """
        if not data:
            return 0

        set_clause = ', '.join([f"{k} = ?" for k in data.keys()])
        values = list(data.values()) + (where_params or [])

        query = f"UPDATE {table} SET {set_clause} WHERE {where}"

        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, values)
                conn.commit()
                affected = cursor.rowcount
                logger.debug(f"Updated {table}: {affected} rows")
                return affected
        except sqlite3.Error as e:
            logger.error(f"Database error updating {table}: {e}")
            raise DatabaseError(f"Failed to update: {e}")

    def delete(self, table: str, where: str, where_params: Optional[List[Any]] = None) -> int:
        """
        Delete records from a table.

        Args:
            table: Table name
            where: WHERE clause
            where_params: WHERE clause parameters

        Returns:
            Number of rows affected

        Raises:
            DatabaseError: If deletion fails
        """
        query = f"DELETE FROM {table} WHERE {where}"

        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, where_params or [])
                conn.commit()
                affected = cursor.rowcount
                logger.debug(f"Deleted from {table}: {affected} rows")
                return affected
        except sqlite3.Error as e:
            logger.error(f"Database error deleting from {table}: {e}")
            raise DatabaseError(f"Failed to delete: {e}")

    def query_all(
        self,
        table: str,
        columns: Optional[List[str]] = None,
        where: Optional[str] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        Query all records from a table.

        Args:
            table: Table name
            columns: Columns to retrieve (None = all)
            where: WHERE clause
            order_by: ORDER BY clause
            limit: LIMIT clause

        Returns:
            List of record dictionaries

        Raises:
            DatabaseError: If query fails
        """
        query_cols = '*'
        if columns:
            query_cols = ', '.join(columns)

        query_parts = [f"SELECT {query_cols} FROM {table}"]
        params = []

        if where:
            query_parts.append(f"WHERE {where}")
            params.extend(where_params if hasattr(where_params, '__iter__') else [where_params])

        if order_by:
            query_parts.append(f"ORDER BY {order_by}")

        if limit:
            query_parts.append(f"LIMIT {limit}")

        query = ' '.join(query_parts)

        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, params)
                rows = cursor.fetchall()
                return [dict(row) for row in rows]
        except sqlite3.Error as e:
            logger.error(f"Database error querying {table}: {e}")
            raise DatabaseError(f"Failed to query: {e}")

    def query_one(
        self,
        table: str,
        columns: Optional[List[str]] = None,
        where: Optional[str] = None,
        where_params: Optional[List[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Query a single record from a table.

        Args:
            table: Table name
            columns: Columns to retrieve
            where: WHERE clause
            where_params: WHERE clause parameters

        Returns:
            Single record dictionary or None

        Raises:
            DatabaseError: If query fails
        """
        results = self.query_all(
            table=table,
            columns=columns,
            where=where,
            where_params=where_params,
            limit=1
        )
        return results[0] if results else None

    def query_by_conditions(
        self,
        table: str,
        conditions: Dict[str, Any],
        columns: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """
        Query records matching multiple conditions.

        Args:
            table: Table name
            conditions: Dictionary of column -> value conditions
            columns: Columns to retrieve

        Returns:
            List of matching records

        Raises:
            DatabaseError: If query fails
        """
        where_parts = []
        params = []

        for key, value in conditions.items():
            if value is not None:
                where_parts.append(f"{key} = ?")
                params.append(value)

        where_clause = ' AND '.join(where_parts) if where_parts else None

        return self.query_all(
            table=table,
            columns=columns,
            where=where_clause,
            where_params=params if where_clause else None
        )

    def begin_transaction(self) -> None:
        """Begin a new transaction."""
        try:
            with self._get_connection() as conn:
                conn.execute("BEGIN")
                logger.debug("Transaction started")
        except sqlite3.Error as e:
            logger.error(f"Failed to begin transaction: {e}")
            raise ConnectionError(f"Transaction initialization failed: {e}")

    def commit_transaction(self) -> None:
        """Commit the current transaction."""
        try:
            with self._get_connection() as conn:
                conn.execute("COMMIT")
                logger.debug("Transaction committed")
        except sqlite3.Error as e:
            logger.error(f"Failed to commit transaction: {e}")
            raise DatabaseError(f"Transaction commit failed: {e}")

    def rollback_transaction(self) -> None:
        """Rollback the current transaction."""
        try:
            with self._get_connection() as conn:
                conn.execute("ROLLBACK")
                logger.debug("Transaction rolled back")
        except sqlite3.Error as e:
            logger.error(f"Failed to rollback transaction: {e}")
            raise DatabaseError(f"Transaction rollback failed: {e}")

    def initialize_system_tables(self) -> bool:
        """
        Initialize system-required tables with default data.

        Returns:
            True if initialization successful

        Raises:
            DatabaseError: If initialization fails
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()

                # Create default admin user if not exists
                cursor.execute("""
                    INSERT OR IGNORE INTO users (username, password_hash, email, role)
                    VALUES (?, ?, ?, ?)
                """, ('admin', 'admin_hash_placeholder', 'admin@aios.local', 'admin'))

                # Initialize audit_log table with default admin event
                cursor.execute("""
                    INSERT OR IGNORE INTO audit_logs (action, actor, entity_type, status)
                    VALUES (?, ?, ?, ?)
                """, ('SYSTEM_INIT', 'system', 'startup', 'COMPLETED'))

                conn.commit()
                logger.info("System tables initialized")
                return True
        except sqlite3.Error as e:
            logger.error(f"System table initialization failed: {e}")
            raise DatabaseError(f"Initializaton failed: {e}")

    def get_table_count(self, table: str) -> int:
        """
        Get count of records in a table.

        Args:
            table: Table name

        Returns:
            Number of records

        Raises:
            DatabaseError: If query fails
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                return cursor.fetchone()[0]
        except sqlite3.Error as e:
            logger.error(f"Database error counting {table}: {e}")
            raise DatabaseError(f"Failed to count: {e}")

    def clear_table(self, table: str) -> int:
        """
        Clear all records from a table.

        Args:
            table: Table name

        Returns:
            Number of records cleared

        Raises:
            DatabaseError: If clear fails
        """
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(f"DELETE FROM {table}")
                count = cursor.rowcount
                conn.commit()
                logger.info(f"Cleared {count} rows from {table}")
                return count
        except sqlite3.Error as e:
            logger.error(f"Database error clearing {table}: {e}")
            raise DatabaseError(f"Failed to clear: {e}")

    def close(self) -> None:
        """Close database connection."""
        if self.conn:
            self.conn.close()
        logger.debug("Database connection closed")