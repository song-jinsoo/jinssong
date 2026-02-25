"""Dependency Injection Container for AIOS

This module provides a DI container for managing service dependencies
with support for:
- Registration and resolution of services
- Singleton and transient lifecycle management
- Circular dependency detection
- Type-safe dependency injection with @inject decorator
"""

import threading
import inspect
from typing import Any, Callable, Dict, Optional, Type, TypeVar, get_type_hints, get_origin, get_args
from functools import wraps
import logging

logger = logging.getLogger(__name__)

T = TypeVar('T')


class CircularDependencyError(Exception):
    """Raised when circular dependencies are detected."""
    pass


class DependencyNotFoundError(Exception):
    """Raised when a dependency cannot be resolved."""
    pass


class DIContainer:
    """
    Dependency Injection Container with singleton and transient lifecycle support.
    
    Supports:
    - Singleton: One instance shared across the application
    - Transient: New instance on each resolution
    
    Example:
        container = DIContainer()
        container.registerSingleton('config', SystemConfig(name='App'))
        container.registerTransient('storage', StorageService)
        
        storage = container.resolve('storage')
    """
    
    _instance: Optional['DIContainer'] = None
    _lock = threading.Lock()
    
    def __new__(cls) -> 'DIContainer':
        """Ensure singleton instance of container itself."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        self._services: Dict[str, Any] = {}
        self._singletons: Dict[str, Any] = {}
        self._factories: Dict[str, Callable] = {}
        self._lifecycles: Dict[str, str] = {}  # 'singleton' or 'transient'
        self._resolving: set = set()  # Track currently resolving for circular dep detection
        self._lock = threading.Lock()
        self._initialized = True
        logger.info("DIContainer initialized")
    
    def registerSingleton(
        self,
        name: str,
        instance: Any = None,
        factory: Optional[Callable[..., Any]] = None
    ) -> None:
        """
        Register a singleton service.
        
        Args:
            name: Service identifier
            instance: Pre-created instance (mutually exclusive with factory)
            factory: Factory function to create instance on first resolve
        """
        with self._lock:
            self._lifecycles[name] = 'singleton'
            if instance is not None:
                self._singletons[name] = instance
                self._services[name] = lambda: instance
            elif factory is not None:
                self._factories[name] = factory
                self._services[name] = factory
            else:
                raise ValueError("Either instance or factory must be provided")
        logger.debug(f"Registered singleton: {name}")
    
    def registerTransient(
        self,
        name: str,
        factory: Callable[..., Any]
    ) -> None:
        """
        Register a transient service (new instance on each resolution).
        
        Args:
            name: Service identifier
            factory: Factory function to create new instance on each resolve
        """
        with self._lock:
            self._lifecycles[name] = 'transient'
            self._factories[name] = factory
            self._services[name] = factory
        logger.debug(f"Registered transient: {name}")
    
    def registerType(
        self,
        name: str,
        class_type: Type[T],
        lifecycle: str = 'singleton'
    ) -> None:
        """
        Register a class type for automatic instantiation.
        
        Args:
            name: Service identifier
            class_type: Class to instantiate
            lifecycle: 'singleton' or 'transient'
        """
        with self._lock:
            self._lifecycles[name] = lifecycle
            self._factories[name] = class_type
            self._services[name] = class_type
        logger.debug(f"Registered type: {name} ({lifecycle})")
    
    def register_instance(self, name: str, instance: Any) -> None:
        """
        Register an existing instance (singleton by default).
        
        Args:
            name: Service identifier
            instance: Pre-created instance
        """
        with self._lock:
            self._lifecycles[name] = 'singleton'
            self._singletons[name] = instance
            self._services[name] = lambda: instance
        logger.debug(f"Registered instance: {name}")
    
    def resolve(self, name: str) -> Any:
        """
        Resolve a service by name.
        
        Args:
            name: Service identifier
            
        Returns:
            Resolved service instance
            
        Raises:
            DependencyNotFoundError: If service not registered
            CircularDependencyError: If circular dependencies detected
        """
        if name not in self._services:
            raise DependencyNotFoundError(f"Service '{name}' not found in container")
        
        # Check for circular dependencies
        if name in self._resolving:
            raise CircularDependencyError(
                f"Circular dependency detected while resolving '{name}'"
            )
        
        self._resolving.add(name)
        try:
            factory = self._factories.get(name)
            lifecycle = self._lifecycles.get(name, 'singleton')
            
            if lifecycle == 'singleton' and name in self._singletons:
                return self._singletons[name]
            
            # Create instance - handle both classes and factory functions
            if factory is not None:
                instance = self._create_instance(factory)
            else:
                instance = self._services[name]()
            
            if lifecycle == 'singleton':
                self._singletons[name] = instance
            
            return instance
        finally:
            self._resolving.discard(name)
    
    def resolve_singleton(self, name: str) -> Any:
        """
        Force resolution as singleton regardless of registration.
        
        Args:
            name: Service identifier
            
        Returns:
            Singleton instance
        """
        if name not in self._services:
            raise DependencyNotFoundError(f"Service '{name}' not found in container")
        
        if name not in self._singletons:
            factory = self._factories.get(name)
            if factory is not None:
                self._singletons[name] = self._create_instance(factory)
            else:
                self._singletons[name] = self._services[name]()
        
        return self._singletons[name]
    
    def _create_instance(self, factory: Callable[..., Any]) -> Any:
        """Create instance resolving constructor dependencies."""
        if not callable(factory):
            return factory
        
        # Get signature and type hints
        try:
            sig = inspect.signature(factory)
            hints = get_type_hints(factory) if hasattr(factory, '__annotations__') else {}
        except (ValueError, TypeError):
            # Fallback for built-ins or classes without introspection
            return factory()
        
        # Resolve dependencies from type hints
        kwargs = {}
        for param_name, param in sig.parameters.items():
            if param_name in ('self', 'cls'):
                continue
            
            # Try to get type from annotations
            param_type = hints.get(param_name)
            if param_type is None:
                continue
            
            # Resolve by type
            try:
                resolved = self._resolve_by_type(param_type)
                if resolved is not None:
                    kwargs[param_name] = resolved
            except DependencyNotFoundError:
                # Parameter has no dependency in container
                pass
        
        try:
            return factory(**kwargs)
        except TypeError:
            # Fallback if constructor signature doesn't match
            return factory()
    
    def _resolve_by_type(self, param_type: Type) -> Optional[Any]:
        """Resolve a dependency by its type annotation."""
        # Handle Optional types
        origin = get_origin(param_type)
        if origin is Union:
            args = get_args(param_type)
            for arg in args:
                if arg is type(None):
                    continue
                try:
                    return self._resolve_by_type(arg)
                except DependencyNotFoundError:
                    continue
        
        # Look up by type name
        type_name = getattr(param_type, '__name__', None)
        if type_name:
            for name, lifecycle in self._lifecycles.items():
                factory = self._factories.get(name)
                if factory is not None:
                    factory_name = getattr(factory, '__name__', None)
                    if factory_name == type_name:
                        return self.resolve(name)
        
        # Try resolving by interface/base class name
        for name in self._services:
            factory = self._factories.get(name)
            if factory is not None and inspect.isclass(factory):
                if issubclass(factory, param_type):
                    return self.resolve(name)
        
        return None
    
    def has(self, name: str) -> bool:
        """Check if service is registered."""
        return name in self._services
    
    def clear(self) -> None:
        """Clear all registered services."""
        with self._lock:
            self._services.clear()
            self._singletons.clear()
            self._factories.clear()
            self._lifecycles.clear()
        logger.info("DIContainer cleared")


# Import for type resolution
from typing import Union, List, Dict, Any, Optional, Type

# Import AIOS core components
from core.queue_manager import QueueManager, PriorityLevel, QueueStatus, QueueItemStatus
from core.scheduler import Scheduler
from core.retry_pattern import RetryService
from core.circuit_breaker import CircuitBreaker
from core.storage import StorageService
from core.transaction_manager import TransactionManager


# Global container instance
_container: Optional[DIContainer] = None
_container_lock = threading.Lock()


def get_container() -> DIContainer:
    """Get the global DI container instance."""
    global _container
    if _container is None:
        with _container_lock:
            if _container is None:
                _container = DIContainer()
    return _container


def set_container(container: DIContainer) -> None:
    """Set the global DI container instance."""
    global _container
    _container = container


def inject(**dependencies: Any) -> Callable:
    """
    Decorator for automatic dependency injection into class methods.
    
    Injects dependencies from the container based on type hints.
    
    Example:
        @inject(config=SystemConfig)
        def __init__(self, config: SystemConfig):
            self.config = config
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            container = get_container()
            
            # Get function signature
            try:
                sig = inspect.signature(func)
                hints = get_type_hints(func) if hasattr(func, '__annotations__') else {}
            except (ValueError, TypeError):
                return func(*args, **kwargs)
            
            # Resolve dependencies
            for param_name, param in sig.parameters.items():
                if param_name in ('self', 'cls', 'args', 'kwargs'):
                    continue
                if param_name in kwargs:
                    continue
                
                param_type = hints.get(param_name)
                if param_type is not None:
                    try:
                        resolved = container._resolve_by_type(param_type)
                        if resolved is not None:
                            kwargs[param_name] = resolved
                    except DependencyNotFoundError:
                        pass
            
            return func(*args, **kwargs)
        return wrapper
    return decorator


def create_test_container() -> DIContainer:
    """
    Create a fresh container for testing.
    
    Returns:
        New DIContainer instance (not singleton)
    """
    # Register test components
    container.registerSingleton("storage", StorageService())
    container = DIContainer()
    container.clear()
    # Register test components
    container.register_singleton('storage', StorageService())
    
    return container
