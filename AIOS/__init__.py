"""Enterprise Business Automation Modules"""

from core.base import (
    SystemConfig, 
    BaseService, 
    ResourceManager, 
    EventBus, 
    ProcessOrchestrator,
    ErrorHandler
)

from core.services import (
    DataProcessingService,
    AlertService,
    ReportingService,
    StorageService
)

from core.config import AIOSConfig

__version__ = "1.0.0"
__all__ = [
    'SystemConfig',
    'BaseService',
    'ResourceManager',
    'EventBus',
    'ProcessOrchestrator',
    'ErrorHandler',
    'DataProcessingService',
    'AlertService',
    'ReportingService',
    'StorageService',
    'AIOSConfig'
]