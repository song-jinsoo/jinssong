"""Dependency injection container for AIOS.

Provides a centralized way to register, resolve, and manage
dependencies across the application.
"""

import asyncio
import logging
from typing import Any, Callable, Dict, List, Optional, Type, Union
from typing import TypeVar

from .logger import setup_logger
from .scheduler import Scheduler
from .queue_manager import QueueManager, PriorityLevel

T = TypeVar('T')


logger = setup_logger(__name__)


class ServiceNotFoundError(Exception):
    """Exception when a requested service is not registered"""
    pass


class DependencyCycleError(Exception):
    """Exception when a circular dependency is detected"""
    pass


class Container:
    """Dependency injection container

    Provides registration and resolution of services with
    support for singletons, factories, and async initialization.

    Example:
        >>> container = Container()
        >>> container.register('scheduler', Scheduler)
        >>> scheduler = container.get('scheduler')
    """

    def __init__(self):
        self._services: Dict[str, Union[T, Callable]] = {}
        self._factories: Dict[str, Callable] = {}
        self._singletons: Dict[str, Any] = {}
        self._is_initialized: bool = False
        self._lock = asyncio.Lock()

    def register(
        self,
        service_name: str,
        service: Union[T, Type],
        singleton: bool = True,
        factory: Optional[Callable] = None
    ) -> None:
        """Register a service

        Args:
            service_name: Name to register service under
            service: Service class or instance
            singleton: If True, use singleton pattern
            factory: Factory function for lazy initialization
        """
        if factory is not None:
            self._factories[service_name] = factory
            self._services[service_name] = None
        else:
            self._services[service_name] = service
            if singleton and not isinstance(service, type):
                self._singletons[service_name] = service

        logger.debug(f"Registered service: {service_name} (singleton={singleton})")

    def register_instance(self, service_name: str, instance: Any) -> None:
        """Register a service instance

        Args:
            service_name: Name to register instance under
            instance: Instance to register
        """
        self._services[service_name] = instance
        self._singletons[service_name] = instance
        logger.debug(f"Registered instance: {service_name}")

    def get(self, service_name: str) -> Any:
        """Get a service instance

        Args:
            service_name: Name of service to retrieve

        Returns:
            Service instance

        Raises:
            ServiceNotFoundError: If service not found
        """
        if service_name not in self._services:
            raise ServiceNotFoundError(f"Service '{service_name}' not found")

        service = self._services[service_name]

        # Return instance if already created
        if service is not None and service_name in self._singletons:
            return self._singletons[service_name]

        # Use factory if available
        if service_name in self._factories:
            return self._create_from_factory(service_name)

        # Return service itself if it's an instance
        if not isinstance(service, type):
            return service

        # Create new instance
        instance = service()
        self._services[service_name] = instance
        self._singletons[service_name] = instance
        return instance

    def _create_from_factory(self, service_name: str) -> Any:
        """Create service from factory

        Args:
            service_name: Name of service to create

        Returns:
            Created service instance
        """
        factory_func = self._factories[service_name]
        
        try:
            loop = asyncio.get_running_loop()
            if asyncio.iscoroutinefunction(factory_func):
                instance = loop.run_until_complete(factory_func())
            else:
                instance = loop.run_in_executor(None, factory_func)
        except RuntimeError:
            # No running loop - create one
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            if asyncio.iscoroutinefunction(factory_func):
                instance = loop.run_until_complete(factory_func())
            else:
                instance = loop.run_in_executor(None, factory_func)
            loop.close()
        
        self._services[service_name] = instance
        self._singletons[service_name] = instance
        return instance

    async def async_get(self, service_name: str) -> Any:
        """Get a service instance with async support

        Args:
            service_name: Name of service to retrieve

        Returns:
            Service instance

        Raises:
            ServiceNotFoundError: If service not found
        """
        if service_name not in self._services:
            raise ServiceNotFoundError(f"Service '{service_name}' not found")

        service = self._services[service_name]

        # Return instance if already created
        if service is not None and service_name in self._singletons:
            return self._singletons[service_name]

        # Use factory if available
        if service_name in self._factories:
            factory_func = self._factories[service_name]
            
            if asyncio.iscoroutinefunction(factory_func):
                instance = await factory_func()
            else:
                instance = await self._get_running_loop().run_in_executor(None, factory_func)
            
            self._services[service_name] = instance
            self._singletons[service_name] = instance
            return instance

        # Return service itself if it's an instance
        if not isinstance(service, type):
            return service

        # Create new instance
        instance = service()
        self._services[service_name] = instance
        self._singletons[service_name] = instance
        return instance

    def _get_running_loop(self) -> asyncio.AbstractEventLoop:
        """Get running loop, create if needed"""
        try:
            return asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            return loop


class DefaultContainer(Container):
    """Default container with pre-configured services for AIOS

    Registers common services like scheduler, queue managers,
    and logger with sensible defaults.
    """

    @staticmethod
    def create() -> 'DefaultContainer':
        """Create a default container with common services"""
        container = DefaultContainer()

        # Register logging configuration
        logger_instance = setup_logger('aios')
        container.register_instance('logger', logger_instance)

        # Register Scheduler
        scheduler_instance = Scheduler()
        container.register_instance('scheduler', scheduler_instance)

        # Register default queue managers
        queues = {}
        queues['critical'] = QueueManager('critical', PriorityLevel.CRITICAL)
        queues['high'] = QueueManager('high', PriorityLevel.HIGH)
        queues['medium'] = QueueManager('medium', PriorityLevel.MEDIUM)
        queues['low'] = QueueManager('low', PriorityLevel.LOW)
        container.register_instance('queues', queues)

        return container
