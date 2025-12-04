#!/usr/bin/env python3
"""
Test script for OCI Kafka connection

This script tests the connection to OCI Streaming using Kafka protocol.
Run this script to verify your OCI Kafka configuration before deploying the function.
"""
import os
import sys
import json
import logging
from datetime import datetime

# Add the function directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from oci_kafka_client import OCIKafkaClient

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

def main():
    """Test OCI Kafka connection."""
    print("OCI Kafka Connection Test")
    print("=" * 50)
    
    # Get configuration from environment or prompt
    bootstrap_servers = os.getenv('OCI_KAFKA_BOOTSTRAP_SERVERS')
    if not bootstrap_servers:
        bootstrap_servers = input("Enter OCI Kafka bootstrap servers (comma-separated): ").strip()
    
    username = os.getenv('OCI_KAFKA_USERNAME')
    if not username:
        username = input("Enter OCI Kafka username (format: oci4cca/user@domain.com/stream-pool-ocid): ").strip()
    
    password = os.getenv('OCI_KAFKA_PASSWORD')
    if not password:
        import getpass
        password = getpass.getpass("Enter OCI Kafka password (AUTH_TOKEN): ").strip()
    
    topic = os.getenv('OCI_KAFKA_TOPIC')
    if not topic:
        topic = input("Enter OCI Kafka topic name (stream name): ").strip()
    
    print("\nTesting connection...")
    
    try:
        # Initialize client
        client = OCIKafkaClient(
            bootstrap_servers=bootstrap_servers,
            username=username,
            password=password,
            topic=topic
        )
        
        # Create a test message
        test_message = {
            "test": True,
            "timestamp": datetime.utcnow().isoformat(),
            "message": "Test message from Azure to OCI Streaming",
            "source": "test_script"
        }
        
        print(f"Sending test message to topic: {topic}")
        print(f"Message: {json.dumps(test_message, indent=2)}")
        
        # Send test message
        client.send_message(test_message, key="test-key")
        
        # Flush to ensure message is sent
        client.flush()
        
        print("\n" + "=" * 50)
        print("✓ Connection successful! Test message sent.")
        print("=" * 50)
        
        # Close connection
        client.close()
        
        return 0
        
    except Exception as e:
        print("\n" + "=" * 50)
        print(f"✗ Connection failed: {str(e)}")
        print("=" * 50)
        logging.exception("Error details:")
        return 1

if __name__ == "__main__":
    sys.exit(main())

