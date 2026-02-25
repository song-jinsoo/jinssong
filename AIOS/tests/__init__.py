"""Test packages for AIOS"""

import unittest
import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from core.base import SystemConfig, EventBus, ResourceManager
from core.services import DataProcessingService, AlertService, ReportingService, StorageService


class TestBaseServices(unittest.TestCase):
    
    def test_system_config(self):
        """Test system configuration"""
        config = SystemConfig(name="TestSystem", version="1.0.0")
        self.assertEqual(config.name, "TestSystem")
        self.assertEqual(config.version, "1.0.0")
    
    def test_event_bus(self):
        """Test event bus functionality"""
        bus = EventBus()
        events = []
        
        def listener(data):
            events.append(data)
        
        bus.subscribe('test_event', listener)
        bus.publish('test_event', {'message': 'test'})
        
        self.assertEqual(events, [{'message': 'test'}])
    
    def test_resource_manager(self):
        """Test resource manager"""
        manager = ResourceManager()
        resource = "test_resource"
        
        manager.register('test_resource', resource)
        
        self.assertEqual(manager.get('test_resource'), resource)
        manager.release('test_resource')
        
        self.assertIsNone(manager.get('test_resource'))


class TestServices(unittest.TestCase):
    
    def setUp(self):
        """Set up test fixtures"""
        self.config = SystemConfig(name="TestSystem")
    
    def test_storage_service(self):
        """Test storage service"""
        storage = StorageService(self.config)
        
        storage.save('test_key', 'test_value')
        self.assertEqual(storage.load('test_key'), 'test_value')
        storage.delete('test_key')
        self.assertIsNone(storage.load('test_key'))
    
    def test_data_processing_service(self):
        """Test data processing service"""
        processor = DataProcessingService(self.config)
        
        def simple_processor(data):
            return [{'processed': True} for _ in data]
        
        processor.add_processor('processor1', simple_processor)
        
        result = processor.execute([])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['processed'], True)
    
    def test_alert_service(self):
        """Test alert service"""
        alert = AlertService(self.config)
        
        alert.send_alert('INFO', 'Test message')
        alert.trigger_alert(True, 'WARNING', 'Alert triggered')
    
    def test_reporting_service(self):
        """Test reporting service"""
        report = ReportingService(self.config)
        
        test_data = {'key': 'value'}
        report_str = report.generate_report(test_data)
        self.assertIn('value', report_str)


if __name__ == '__main__':
    unittest.main()