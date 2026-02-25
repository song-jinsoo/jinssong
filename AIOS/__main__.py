"""AIOS - Main Application Entry Point"""

import sys
import logging
from core.base import (
    SystemConfig, 
    EventBus, 
    ResourceManager, 
    ProcessOrchestrator
)
from core.services import (
    DataProcessingService, 
    AlertService, 
    ReportingService, 
    StorageService
)


def setup_logging():
    """Configure default logging"""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )


class AIOS:
    """AIOS - Main application controller"""
    
    def __init__(self, config: SystemConfig):
        self.config = config
        self.event_bus = EventBus()
        self.resource_manager = ResourceManager()
        self.orchestrator = ProcessOrchestrator(self.event_bus)
        
        # Initialize services
        self.services = {}
        self._initialize()
    
    def _initialize(self):
        """Initialize all core components"""
        self.services['data_processing'] = DataProcessingService(self.config)
        self.services['alerts'] = AlertService(self.config)
        self.services['reporting'] = ReportingService(self.config)
        self.services['storage'] = StorageService(self.config)
        
        log = logging.getLogger(__name__)
        log.info(f"{self.config.name} v{self.config.version} initialized")
    
    def register_service(self, name: str, service):
        """Register custom service"""
        self.services[name] = service
        self.resource_manager.register(name, service)
    
    def execute_workflow(self, workflow_name: str, steps):
        """Execute a workflow"""
        if workflow_name not in self.services:
            raise ValueError(f"Service not found: {workflow_name}")
        
        if workflow_name == 'data_processing':
            service = self.services[workflow_name]
            service.execute(*steps)
    
    def start(self):
        """Start the AIOS system"""
        logging.info("Starting AIOS system...")
        
        # Initialize all services
        for service in self.services.values():
            service.initialize()
        
        logging.info("AIOS system is ready")
    
    def stop(self):
        """Stop the AIOS system"""
        logging.info("Stopping AIOS system...")
        for service in self.services.values():
            service.initialize()
            self.resource_manager.release(service.name)
        logging.info("AIOS system stopped")


def main():
    """Main entry point"""
    setup_logging()
    
    # Create configuration
    config = SystemConfig(
        name="AIOS",
        version="1.0.0",
        environment="development",
        debug=False
    )
    
    # Create and start AIOS
    aios = AIOS(config)
    aios.start()
    
    # Example usage
    try:
        # Use storage service
        storage = aios.services['storage']
        storage.save('test_key', 'test_value')
        
        # Use data processing service
        processor = aios.services['data_processing']
        processor.add_processor('simple_transform', lambda x: [item for item in x])
        processor.execute([])
        
    except Exception as e:
        logging.error(f"Error during operation: {e}", exc_info=True)
    
    aios.stop()


if __name__ == "__main__":
    main()