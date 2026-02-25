"""Transaction Manager with Two-Phase Commit

This module provides:
- Transaction manager with phase tracking (prepare, commit, rollback)
- Two-phase commit implementation for distributed operations
- Transaction isolation level management
- Transaction context manager for automatic rollback
- Record transaction operations in audit_logs
- Support for deferred commit for batch operations
- Deadlock detection and handling
"""

import uuid
import time
import logging
import threading
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from enum import Enum
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Tuple
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


class TransactionStatus(Enum):
    """Transaction lifecycle states"""
    BEGIN = "BEGIN"
    PREPARING = "PREPARING"
    PREPARED = "PREPARED"
    COMMITTING = "COMMITTING"
    COMMITTED = "COMMITTED"
    ROLLING_BACK = "ROLLING_BACK"
    ROLLED_BACK = "ROLLED_BACK"
    FAILED = "FAILED"


class IsolationLevel(Enum):
    """Transaction isolation levels"""
    READ_UNCOMMITTED = "READ_UNCOMMITTED"
    READ_COMMITTED = "READ_COMMITTED"
    REPEATABLE_READ = "REPEATABLE_READ"
    SERIALIZABLE = "SERIALIZABLE"


class TransactionError(Exception):
    """Base exception for transaction errors"""
    pass


class PrepareError(TransactionError):
    """Raised when prepare phase fails"""
    pass


class CommitError(TransactionError):
    """Raised when commit phase fails"""
    pass


class RollbackError(TransactionError):
    """Raised when rollback fails"""
    pass


class DeadlockError(TransactionError):
    """Raised when deadlock is detected"""
    pass


@dataclass
class TransactionMetadata:
    """Transaction metadata tracking"""
    transaction_id: str
    start_time: datetime
    status: TransactionStatus
    isolation_level: IsolationLevel
    trace_id: Optional[str] = None
    end_time: Optional[datetime] = None
    savepoints: List[str] = field(default_factory=list)
    deferred_operations: List[Callable] = field(default_factory=list)
    participants: List[str] = field(default_factory=list)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for logging/audit"""
        return {
            "transaction_id": self.transaction_id,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "status": self.status.value,
            "isolation_level": self.isolation_level.value,
            "trace_id": self.trace_id,
            "savepoints": self.savepoints,
            "participant_count": len(self.participants)
        }


@dataclass
class TransactionMetrics:
    """Transaction metrics tracking"""
    transaction_count: int = 0
    commit_count: int = 0
    rollback_count: int = 0
    deadlock_count: int = 0
    avg_duration_ms: float = 0.0
    total_duration_ms: float = 0.0


class AuditLogger:
    """Audit logging for transaction operations"""
    
    def __init__(self, log_file: Optional[str] = None):
        self.log_file = log_file
        self._lock = threading.Lock()
        self._logs: List[Dict[str, Any]] = []
    
    def log_transaction_event(
        self,
        event_type: str,
        transaction_id: str,
        details: Dict[str, Any]
    ) -> None:
        """Log a transaction event to audit logs"""
        event = {
            "timestamp": datetime.now().isoformat(),
            "event_type": event_type,
            "transaction_id": transaction_id,
            "details": details
        }
        
        with self._lock:
            self._logs.append(event)
            if self.log_file:
                self._write_to_file(event)
        
        logger.info(f"Transaction audit: {event_type} - {transaction_id}")
    
    def _write_to_file(self, event: Dict[str, Any]) -> None:
        """Write audit event to file"""
        import json
        try:
            with open(self.log_file, 'a') as f:
                f.write(json.dumps(event) + "\n")
        except Exception as e:
            logger.error(f"Failed to write audit log: {e}")
    
    def get_logs(
        self,
        transaction_id: Optional[str] = None,
        event_type: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Retrieve audit logs with optional filtering"""
        with self._lock:
            logs = self._logs.copy()
        
        if transaction_id:
            logs = [l for l in logs if l.get("transaction_id") == transaction_id]
        if event_type:
            logs = [l for l in logs if l.get("event_type") == event_type]
        
        return logs


class TransactionManager:
    """Transaction manager with two-phase commit support
    
    Features:
    - Transaction lifecycle management: BEGIN → PREPARE → COMMIT/ROLLBACK
    - Multiple isolation levels support
    - Savepoint support for nested transactions
    - Deadlock detection with timeout
    - Automatic rollback on exception
    - Deferred commit for batch operations
    - Transaction metrics and audit logging
    
    Example:
        # Using context manager
        with transaction_manager.Transaction(isolation_level="SERIALIZABLE") as tx:
            tx.execute("INSERT INTO table VALUES (?, ?)", (1, "data"))
            tx.execute_batch([("INSERT ...", ...), ("UPDATE ...", ...)])
        
        # Using decorator
        @transaction_manager.transaction(isolation_level="REPEATABLE_READ")
        def my_function(tx):
            tx.execute("SELECT * FROM table")
    """
    
    # Default configuration
    DEFAULT_ISOLATION_LEVEL = IsolationLevel.REPEATABLE_READ
    DEFAULT_DEADLOCK_TIMEOUT = 30.0  # seconds
    DEFAULT_COMMIT_RETRY_COUNT = 3
    
    def __init__(
        self,
        db_connection: Optional[sqlite3.Connection] = None,
        audit_log_file: Optional[str] = None,
        deadlock_timeout: float = DEFAULT_DEADLOCK_TIMEOUT
    ):
        """Initialize TransactionManager
        
        Args:
            db_connection: Database connection for transactions
            audit_log_file: Optional file path for audit logs
            deadlock_timeout: Timeout in seconds for deadlock detection
        """
        self._db_connection = db_connection
        self._audit_logger = AuditLogger(audit_log_file)
        self._deadlock_timeout = deadlock_timeout
        
        # Transaction state
        self._current_transaction: Optional[TransactionMetadata] = None
        self._transactions: Dict[str, TransactionMetadata] = {}
        self._lock = threading.Lock()
        
        # Metrics
        self._metrics = TransactionMetrics()
        self._metrics_lock = threading.Lock()
        
        # Connection management for auto-retry
        self._commit_retry_count = self.DEFAULT_COMMIT_RETRY_COUNT
        
        # Deferred commit queue
        self._deferred_commits: Dict[str, List[Tuple[str, Tuple]]] = {}
        
        logger.info("TransactionManager initialized")
    
    @property
    def metrics(self) -> TransactionMetrics:
        """Get current transaction metrics"""
        with self._metrics_lock:
            return TransactionMetrics(
                transaction_count=self._metrics.transaction_count,
                commit_count=self._metrics.commit_count,
                rollback_count=self._metrics.rollback_count,
                deadlock_count=self._metrics.deadlock_count,
                avg_duration_ms=self._metrics.avg_duration_ms,
                total_duration_ms=self._metrics.total_duration_ms
            )
    
    def _update_metrics(
        self,
        commit: bool = False,
        rollback: bool = False,
        deadlock: bool = False,
        duration_ms: float = 0.0
    ) -> None:
        """Update transaction metrics"""
        with self._metrics_lock:
            if commit:
                self._metrics.commit_count += 1
            if rollback:
                self._metrics.rollback_count += 1
            if deadlock:
                self._metrics.deadlock_count += 1
            
            self._metrics.transaction_count += 1
            self._metrics.total_duration_ms += duration_ms
            
            if self._metrics.transaction_count > 0:
                self._metrics.avg_duration_ms = (
                    self._metrics.total_duration_ms / self._metrics.transaction_count
                )
    
    def set_db_connection(self, db_connection: sqlite3.Connection) -> None:
        """Set database connection"""
        self._db_connection = db_connection
    
    def set_trace_id(self, trace_id: str) -> None:
        """Set distributed tracing ID for current transaction"""
        if self._current_transaction:
            self._current_transaction.trace_id = trace_id
    
    def begin(
        self,
        isolation_level: Optional[IsolationLevel] = None,
        trace_id: Optional[str] = None
    ) -> TransactionMetadata:
        """Begin a new transaction
        
        Args:
            isolation_level: Transaction isolation level
            trace_id: Optional distributed tracing ID
            
        Returns:
            TransactionMetadata for the new transaction
            
        Raises:
            TransactionError: If a transaction is already in progress
        """
        with self._lock:
            if self._current_transaction is not None:
                raise TransactionError(
                    f"Transaction already in progress: {self._current_transaction.transaction_id}"
                )
            
            transaction_id = str(uuid.uuid4())
            isolation = isolation_level or self.DEFAULT_ISOLATION_LEVEL
            
            tx_metadata = TransactionMetadata(
                transaction_id=transaction_id,
                start_time=datetime.now(),
                status=TransactionStatus.BEGIN,
                isolation_level=isolation,
                trace_id=trace_id
            )
            
            self._current_transaction = tx_metadata
            self._transactions[transaction_id] = tx_metadata
            
            # Apply isolation level to database connection
            if self._db_connection:
                self._apply_isolation_level(isolation)
            
            self._audit_logger.log_transaction_event(
                "TRANSACTION_BEGIN",
                transaction_id,
                tx_metadata.to_dict()
            )
            
            logger.info(
                f"Transaction started: {transaction_id} "
                f"isolation={isolation.value}"
            )
            
            return tx_metadata
    
    def _apply_isolation_level(self, isolation_level: IsolationLevel) -> None:
        """Apply isolation level to database connection"""
        if not self._db_connection:
            return
        
        isolation_map = {
            IsolationLevel.READ_UNCOMMITTED: "READ UNCOMMITTED",
            IsolationLevel.READ_COMMITTED: "READ COMMITTED",
            IsolationLevel.REPEATABLE_READ: "REPEATABLE READ",
            IsolationLevel.SERIALIZABLE: "SERIALIZABLE"
        }
        
        sql_level = isolation_map.get(isolation_level, "REPEATABLE READ")
        try:
            self._db_connection.execute(f"PRAGMA isolation_level = {sql_level}")
        except sqlite3.Error as e:
            logger.warning(f"Failed to set isolation level: {e}")
    
    def prepare(self) -> TransactionMetadata:
        """Prepare phase of two-phase commit
        
        Validates that the transaction can be committed.
        
        Returns:
            TransactionMetadata after prepare
            
        Raises:
            PrepareError: If prepare phase fails
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            if tx.status != TransactionStatus.BEGIN:
                raise PrepareError(
                    f"Invalid state for prepare: {tx.status.value}"
                )
            
            tx.status = TransactionStatus.PREPARING
            
            self._audit_logger.log_transaction_event(
                "TRANSACTION_PREPARE",
                tx.transaction_id,
                {"status": tx.status.value}
            )
            
            logger.info(f"Transaction preparing: {tx.transaction_id}")
            
            # Validate prepared state (check all participants)
            try:
                # Placeholder for participant validation
                # In real implementation, would validate all distributed participants
                tx.status = TransactionStatus.PREPARED
                
                self._audit_logger.log_transaction_event(
                    "TRANSACTION_PREPARED",
                    tx.transaction_id,
                    {"status": tx.status.value}
                )
                
                logger.info(f"Transaction prepared: {tx.transaction_id}")
                
            except Exception as e:
                tx.status = TransactionStatus.FAILED
                raise PrepareError(f"Prepare failed: {e}")
            
            return tx
    
    def commit(self) -> TransactionMetadata:
        """Commit the current transaction
        
        Returns:
            TransactionMetadata after commit
            
        Raises:
            CommitError: If commit fails
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            # Handle deferred commits first
            if tx.transaction_id in self._deferred_commits:
                self._execute_deferred_commits(tx.transaction_id)
            
            # Check if we should use two-phase commit
            if tx.status == TransactionStatus.PREPARED:
                return self._two_phase_commit()
            
            # Direct commit
            tx.status = TransactionStatus.COMMITTING
            
            start_time = time.time()
            
            try:
                if self._db_connection:
                    # Execute with auto-retry on connection error
                    self._commit_with_retry()
                
                tx.status = TransactionStatus.COMMITTED
                tx.end_time = datetime.now()
                
                duration_ms = (time.time() - start_time) * 1000
                self._update_metrics(commit=True, duration_ms=duration_ms)
                
                self._audit_logger.log_transaction_event(
                    "TRANSACTION_COMMIT",
                    tx.transaction_id,
                    {"status": tx.status.value, "duration_ms": duration_ms}
                )
                
                logger.info(
                    f"Transaction committed: {tx.transaction_id} "
                    f"duration={duration_ms:.2f}ms"
                )
                
            except Exception as e:
                tx.status = TransactionStatus.FAILED
                # Attempt rollback on commit error
                self._rollback_connection()
                raise CommitError(f"Commit failed: {e}")
            
            finally:
                self._cleanup_transaction(tx.transaction_id)
            
            return tx
    
    def _commit_with_retry(self) -> None:
        """Commit with automatic retry on connection error"""
        last_error = None
        for attempt in range(self._commit_retry_count):
            try:
                self._db_connection.commit()
                return
            except sqlite3.OperationalError as e:
                last_error = e
                logger.warning(
                    f"Commit attempt {attempt + 1} failed: {e}. Retrying..."
                )
                self._rollback_connection()
                time.sleep(0.1 * (attempt + 1))  # Exponential backoff
        
        raise CommitError(f"Commit failed after {self._commit_retry_count} attempts: {last_error}")
    
    def _rollback_connection(self) -> None:
        """Rollback database connection on error"""
        try:
            if self._db_connection:
                self._db_connection.rollback()
                logger.info("Connection rolled back")
        except sqlite3.Error as e:
            logger.error(f"Failed to rollback connection: {e}")
    
    def _two_phase_commit(self) -> TransactionMetadata:
        """Execute two-phase commit
        
        Returns:
            TransactionMetadata after two-phase commit
        """
        tx = self._current_transaction
        
        try:
            # Phase 1: Prepare (already done)
            logger.info(f"Two-phase commit: executing phase 2 for {tx.transaction_id}")
            
            # Phase 2: Commit
            if self._db_connection:
                self._commit_with_retry()
            
            tx.status = TransactionStatus.COMMITTED
            tx.end_time = datetime.now()
            
            duration_ms = (tx.end_time - tx.start_time).total_seconds() * 1000
            self._update_metrics(commit=True, duration_ms=duration_ms)
            
            self._audit_logger.log_transaction_event(
                "TRANSACTION_TWO_PHASE_COMMIT",
                tx.transaction_id,
                {"status": tx.status.value, "duration_ms": duration_ms}
            )
            
            logger.info(f"Two-phase commit completed: {tx.transaction_id}")
            
        except Exception as e:
            tx.status = TransactionStatus.FAILED
            raise CommitError(f"Two-phase commit failed: {e}")
        
        finally:
            self._cleanup_transaction(tx.transaction_id)
        
        return tx
    
    def rollback(self, savepoint_name: Optional[str] = None) -> TransactionMetadata:
        """Rollback the current transaction or to a savepoint
        
        Args:
            savepoint_name: Optional savepoint name to rollback to
            
        Returns:
            TransactionMetadata after rollback
            
        Raises:
            RollbackError: If rollback fails
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            if savepoint_name:
                # Rollback to savepoint
                return self._rollback_to_savepoint(savepoint_name)
            
            tx.status = TransactionStatus.ROLLING_BACK
            
            start_time = time.time()
            
            try:
                if self._db_connection:
                    self._db_connection.rollback()
                
                tx.status = TransactionStatus.ROLLED_BACK
                tx.end_time = datetime.now()
                
                duration_ms = (time.time() - start_time) * 1000
                self._update_metrics(rollback=True, duration_ms=duration_ms)
                
                self._audit_logger.log_transaction_event(
                    "TRANSACTION_ROLLBACK",
                    tx.transaction_id,
                    {"status": tx.status.value, "duration_ms": duration_ms}
                )
                
                logger.info(f"Transaction rolled back: {tx.transaction_id}")
                
            except Exception as e:
                tx.status = TransactionStatus.FAILED
                raise RollbackError(f"Rollback failed: {e}")
            
            finally:
                self._cleanup_transaction(tx.transaction_id)
            
            return tx
    
    def _rollback_to_savepoint(self, savepoint_name: str) -> TransactionMetadata:
        """Rollback to a specific savepoint
        
        Args:
            savepoint_name: Name of savepoint to rollback to
            
        Returns:
            TransactionMetadata after rollback
        """
        tx = self._current_transaction
        
        if savepoint_name not in tx.savepoints:
            raise RollbackError(f"Savepoint not found: {savepoint_name}")
        
        try:
            if self._db_connection:
                self._db_connection.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
            
            # Remove savepoints after the target
            idx = tx.savepoints.index(savepoint_name)
            tx.savepoints = tx.savepoints[:idx + 1]
            
            self._audit_logger.log_transaction_event(
                "TRANSACTION_ROLLBACK_TO_SAVEPOINT",
                tx.transaction_id,
                {"savepoint": savepoint_name, "remaining": tx.savepoints}
            )
            
            logger.info(f"Rolled back to savepoint: {savepoint_name}")
            
        except sqlite3.Error as e:
            raise RollbackError(f"Savepoint rollback failed: {e}")
        
        return tx
    
    def savepoint(self, name: Optional[str] = None) -> str:
        """Create a savepoint within the current transaction
        
        Args:
            name: Optional savepoint name (auto-generated if not provided)
            
        Returns:
            Savepoint name
            
        Raises:
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            savepoint_name = name or f"sp_{len(tx.savepoints)}_{int(time.time() * 1000)}"
            
            try:
                if self._db_connection:
                    self._db_connection.execute(
                        f"SAVEPOINT {savepoint_name}"
                    )
                
                tx.savepoints.append(savepoint_name)
                
                self._audit_logger.log_transaction_event(
                    "TRANSACTION_SAVEPOINT",
                    tx.transaction_id,
                    {"savepoint": savepoint_name, "total": len(tx.savepoints)}
                )
                
                logger.info(f"Savepoint created: {savepoint_name}")
                
            except sqlite3.Error as e:
                raise TransactionError(f"Savepoint creation failed: {e}")
            
            return savepoint_name
    
    def release_savepoint(self, name: str) -> None:
        """Release a savepoint
        
        Args:
            name: Savepoint name to release
            
        Raises:
            TransactionError: If savepoint not found
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            if name not in tx.savepoints:
                raise TransactionError(f"Savepoint not found: {name}")
            
            try:
                if self._db_connection:
                    self._db_connection.execute(
                        f"RELEASE SAVEPOINT {name}"
                    )
                
                tx.savepoints.remove(name)
                
                self._audit_logger.log_transaction_event(
                    "TRANSACTION_RELEASE_SAVEPOINT",
                    tx.transaction_id,
                    {"savepoint": name, "remaining": tx.savepoints}
                )
                
                logger.info(f"Savepoint released: {name}")
                
            except sqlite3.Error as e:
                raise TransactionError(f"Savepoint release failed: {e}")
    
    def defer_commit(self, operation: str, params: Tuple) -> None:
        """Defer a commit operation for batch execution
        
        Args:
            operation: SQL operation string
            params: Parameters for the operation
            
        Raises:
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            if tx.transaction_id not in self._deferred_commits:
                self._deferred_commits[tx.transaction_id] = []
            
            self._deferred_commits[tx.transaction_id].append((operation, params))
            
            self._audit_logger.log_transaction_event(
                "TRANSACTION_DEFER_COMMIT",
                tx.transaction_id,
                {"operation": operation, "queue_size": len(self._deferred_commits[tx.transaction_id])}
            )
            
            logger.debug(f"Operation deferred: {operation}")
    
    def _execute_deferred_commits(self, transaction_id: str) -> None:
        """Execute all deferred commits for a transaction"""
        if transaction_id not in self._deferred_commits:
            return
        
        operations = self._deferred_commits[transaction_id]
        
        try:
            for operation, params in operations:
                if self._db_connection:
                    self._db_connection.execute(operation, params)
            
            logger.info(f"Executed {len(operations)} deferred operations")
            
        except sqlite3.Error as e:
            raise CommitError(f"Deferred commit execution failed: {e}")
        
        finally:
            del self._deferred_commits[transaction_id]
    
    def check_deadlock(self) -> bool:
        """Check for potential deadlock conditions
        
        Returns:
            True if deadlock detected, False otherwise
        """
        # Simplified deadlock detection
        # In production, would analyze lock graph and waiting transactions
        with self._lock:
            if not self._current_transaction:
                return False
            
            tx = self._current_transaction
            elapsed = (datetime.now() - tx.start_time).total_seconds()
            
            if elapsed > self._deadlock_timeout:
                logger.warning(
                    f"Potential deadlock detected for transaction: {tx.transaction_id}"
                )
                self._update_metrics(deadlock=True)
                return True
            
            return False
    
    def _cleanup_transaction(self, transaction_id: str) -> None:
        """Clean up transaction state"""
        with self._lock:
            if transaction_id in self._transactions:
                del self._transactions[transaction_id]
            
            if self._current_transaction and self._current_transaction.transaction_id == transaction_id:
                self._current_transaction = None
            
            # Clean up deferred commits
            if transaction_id in self._deferred_commits:
                del self._deferred_commits[transaction_id]
    
    def execute(
        self,
        operation: str,
        params: Tuple = (),
        deferred: bool = False
    ) -> Any:
        """Execute an operation within the current transaction
        
        Args:
            operation: SQL operation string
            params: Parameters for the operation
            deferred: If True, defer commit until explicitly committed
            
        Returns:
            Query results if applicable
            
        Raises:
            TransactionError: If no transaction is in progress
        """
        with self._lock:
            if not self._current_transaction:
                raise TransactionError("No transaction in progress")
            
            tx = self._current_transaction
            
            if deferred:
                self.defer_commit(operation, params)
                return None
            
            try:
                if self._db_connection:
                    cursor = self._db_connection.execute(operation, params)
                    # Return results for SELECT queries
                    if operation.strip().upper().startswith("SELECT"):
                        return cursor.fetchall()
                    return cursor.rowcount
                
                # Mock execution if no database connection
                logger.debug(f"Executed: {operation} with params {params}")
                return None
                
            except sqlite3.OperationalError as e:
                if "database is locked" in str(e):
                    # Deadlock scenario
                    raise DeadlockError(f"Deadlock detected: {e}")
                raise
    
    def execute_batch(
        self,
        operations: List[Tuple[str, Tuple]],
        deferred: bool = False
    ) -> List[Any]:
        """Execute multiple operations within the current transaction
        
        Args:
            operations: List of (operation, params) tuples
            deferred: If True, defer commit until explicitly committed
            
        Returns:
            List of results for each operation
            
        Raises:
            TransactionError: If no transaction is in progress
        """
        results = []
        
        for operation, params in operations:
            result = self.execute(operation, params, deferred=deferred)
            results.append(result)
        
        return results
    
    def get_transaction_status(
        self,
        transaction_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Get status of a transaction
        
        Args:
            transaction_id: Specific transaction ID (current if not provided)
            
        Returns:
            Transaction status dictionary or None
        """
        with self._lock:
            if transaction_id:
                tx = self._transactions.get(transaction_id)
            else:
                tx = self._current_transaction
            
            if tx:
                return tx.to_dict()
            return None
    
    @contextmanager
    def Transaction(
        self,
        isolation_level: Optional[str] = None,
        trace_id: Optional[str] = None,
        use_two_phase_commit: bool = False
    ):
        """Context manager for transactions
        
        Args:
            isolation_level: Transaction isolation level as string
            trace_id: Optional distributed tracing ID
            use_two_phase_commit: Whether to use two-phase commit
            
        Yields:
            Transaction context with execute methods
            
        Example:
            with tm.Transaction(isolation_level="SERIALIZABLE") as tx:
                tx.execute("INSERT INTO table VALUES (?, ?)", (1, "data"))
                tx.execute_batch([("UPDATE ...", ...), ("DELETE ...", ...)])
        """
        # Convert string to IsolationLevel
        level = None
        if isolation_level:
            level = IsolationLevel[isolation_level]
        
        # Begin transaction
        self.begin(isolation_level=level, trace_id=trace_id)
        
        # Store two-phase commit flag
        self._use_two_phase_commit = use_two_phase_commit
        
        tx_context = TransactionContext(self)
        
        try:
            yield tx_context
            
            # Prepare phase for two-phase commit
            if use_two_phase_commit:
                self.prepare()
            
            # Commit
            self.commit()
            
        except Exception as e:
            # Automatic rollback on exception
            logger.error(f"Transaction failed, rolling back: {e}")
            try:
                self.rollback()
            except Exception as rollback_error:
                logger.error(f"Rollback failed: {rollback_error}")
            raise
    
    def _cleanup(self) -> None:
        """Clean up all transaction state (for testing)"""
        with self._lock:
            self._transactions.clear()
            self._current_transaction = None
            self._deferred_commits.clear()
            self._metrics = TransactionMetrics()


class TransactionContext:
    """Context object for transaction operations"""
    
    def __init__(self, manager: TransactionManager):
        self._manager = manager
    
    def execute(
        self,
        operation: str,
        params: Tuple = (),
        deferred: bool = False
    ) -> Any:
        """Execute an operation within the transaction"""
        return self._manager.execute(operation, params, deferred)
    
    def execute_batch(
        self,
        operations: List[Tuple[str, Tuple]],
        deferred: bool = False
    ) -> List[Any]:
        """Execute batch operations within the transaction"""
        return self._manager.execute_batch(operations, deferred)
    
    def savepoint(self, name: Optional[str] = None) -> str:
        """Create a savepoint"""
        return self._manager.savepoint(name)
    
    def rollback_to(self, savepoint_name: str) -> None:
        """Rollback to a savepoint"""
        self._manager.rollback(savepoint_name)
    
    @property
    def transaction_id(self) -> Optional[str]:
        """Get current transaction ID"""
        if self._manager._current_transaction:
            return self._manager._current_transaction.transaction_id
        return None


# Decorator for transaction support
def transaction(
    isolation_level: Optional[str] = None,
    use_two_phase_commit: bool = False
) -> Callable:
    """Decorator for transaction support
    
    Args:
        isolation_level: Transaction isolation level
        use_two_phase_commit: Whether to use two-phase commit
        
    Returns:
        Decorated function with transaction support
        
    Example:
        @transaction(isolation_level="SERIALIZABLE")
        def my_function(tx):
            tx.execute("SELECT * FROM table")
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Create a new TransactionManager if needed
            # In production, would get from DI container
            manager = kwargs.pop('_transaction_manager', None)
            
            if manager is None:
                manager = TransactionManager()
            
            level = IsolationLevel[isolation_level] if isolation_level else None
            
            with manager.Transaction(
                isolation_level=isolation_level,
                use_two_phase_commit=use_two_phase_commit
            ) as tx:
                return func(tx, *args, **kwargs)
        
        return wrapper
    return decorator


def two_phase_commit(
    isolation_level: Optional[str] = None
) -> Callable:
    """Decorator for two-phase commit transactions
    
    Args:
        isolation_level: Transaction isolation level
        
    Returns:
        Decorated function with two-phase commit support
        
    Example:
        @two_phase_commit(isolation_level="REPEATABLE_READ")
        def distributed_operation(tx):
            tx.execute("UPDATE accounts SET balance = balance - ?", (amount,))
            tx.execute("UPDATE accounts SET balance = balance + ?", (amount,))
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            manager = kwargs.pop('_transaction_manager', None)
            
            if manager is None:
                manager = TransactionManager()
            
            level = IsolationLevel[isolation_level] if isolation_level else None
            
            with manager.Transaction(
                isolation_level=isolation_level,
                use_two_phase_commit=True
            ) as tx:
                result = func(tx, *args, **kwargs)
                # Explicit prepare and commit for two-phase
                manager.prepare()
                manager.commit()
                return result
        
        return wrapper
    return decorator


# Global transaction manager instance
_global_manager: Optional[TransactionManager] = None
_manager_lock = threading.Lock()


def get_transaction_manager() -> TransactionManager:
    """Get the global TransactionManager instance"""
    global _global_manager
    
    if _global_manager is None:
        with _manager_lock:
            if _global_manager is None:
                _global_manager = TransactionManager()
    
    return _global_manager


def set_transaction_manager(manager: TransactionManager) -> None:
    """Set the global TransactionManager instance"""
    global _global_manager
    _global_manager = manager
