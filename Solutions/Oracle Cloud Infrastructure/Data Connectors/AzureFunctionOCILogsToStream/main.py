"""
Main Azure Function for Sending Logs from Azure Event Hub to OCI Streaming

This function orchestrates the process of reading events from Azure Event Hub
and sending them to OCI Streaming service using Kafka protocol. It uses modular
components that can be tested and replaced independently.
"""
import json
import os
import logging
import azure.functions as func
from typing import List, Dict, Any

from .oci_kafka_client import OCIKafkaClient

# Note: eventhub_reader is not used when using Azure Functions Event Hub trigger binding
# The trigger binding automatically handles Event Hub consumption
# eventhub_reader is available for testing or alternative scenarios


# Configure logging
logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.ERROR)
logging.getLogger('kafka').setLevel(logging.WARNING)

# Environment variables - Event Hub Configuration
EVENTHUB_CONNECTION_STRING = os.getenv('EventHubConnectionString', '')
EVENTHUB_NAME = os.getenv('EventHubName', '')
EVENTHUB_FULLY_QUALIFIED_NAMESPACE = os.getenv('EventHubFullyQualifiedNamespace', '')
EVENTHUB_CONSUMER_GROUP = os.getenv('EventHubConsumerGroup', '$Default')
USE_MANAGED_IDENTITY = os.getenv('UseManagedIdentity', 'false').lower() == 'true'

# Environment variables - OCI Kafka Configuration
OCI_KAFKA_BOOTSTRAP_SERVERS = os.environ['OCIKafkaBootstrapServers']
OCI_KAFKA_USERNAME = os.environ['OCIKafkaUsername']
OCI_KAFKA_PASSWORD = os.environ['OCIKafkaPassword']
OCI_KAFKA_TOPIC = os.environ['OCIKafkaTopic']

# Optional configuration
BATCH_SIZE = int(os.getenv('BatchSize', '100'))  # Events per batch
MESSAGE_KEY = os.getenv('MessageKey', None)  # Optional message key for partitioning
MAX_EVENTS_PER_EXECUTION = int(os.getenv('MaxEventsPerExecution', '1000'))  # Max events to process per execution


def main(events: func.EventHubEvent) -> None:
    """
    Main function entry point for Azure Function.
    
    This function is triggered by Event Hub events and orchestrates:
    1. Reading events from Azure Event Hub
    2. Transforming events as needed
    3. Sending events to OCI Streaming service via Kafka
    
    Args:
        events: Azure Functions Event Hub trigger object (can be single event or batch)
    """
    logging.info('Azure Event Hub to OCI Streaming function started.')
    
    try:
        # Initialize OCI Kafka client (black box interface)
        oci_client = OCIKafkaClient(
            bootstrap_servers=OCI_KAFKA_BOOTSTRAP_SERVERS,
            username=OCI_KAFKA_USERNAME,
            password=OCI_KAFKA_PASSWORD,
            topic=OCI_KAFKA_TOPIC
        )
        
        # Process events from Event Hub trigger
        events_list = []
        if isinstance(events, list):
            events_list = events
        else:
            events_list = [events]
        
        # Extract event data
        event_data_list = []
        for event in events_list:
            try:
                # Get event body
                event_body = event.get_body()
                
                # Try to parse as JSON
                try:
                    if isinstance(event_body, bytes):
                        event_dict = json.loads(event_body.decode('utf-8'))
                    else:
                        event_dict = json.loads(event_body)
                except (json.JSONDecodeError, AttributeError):
                    # If not JSON, wrap in a dictionary
                    if isinstance(event_body, bytes):
                        event_str = event_body.decode('utf-8')
                    else:
                        event_str = str(event_body)
                    event_dict = {
                        "raw_data": event_str,
                        "content_type": "text/plain"
                    }
                
                # Add metadata
                # Get partition_id from event (the actual partition where event was received)
                # partition_id is the correct attribute for received events
                partition_id = None
                if hasattr(event, 'partition_id'):
                    partition_id = event.partition_id
                elif hasattr(event, 'metadata') and event.metadata:
                    # Fallback: try to get from metadata if available
                    partition_id = event.metadata.get('PartitionId') or event.metadata.get('partition_id')
                
                event_dict["_metadata"] = {
                    "partition_id": partition_id,
                    "partition_key": event.partition_key if hasattr(event, 'partition_key') else None,
                    "sequence_number": event.sequence_number if hasattr(event, 'sequence_number') else None,
                    "offset": event.offset if hasattr(event, 'offset') else None,
                    "enqueued_time": event.enqueued_time.isoformat() if hasattr(event, 'enqueued_time') and event.enqueued_time else None,
                    "properties": dict(event.properties) if hasattr(event, 'properties') and event.properties else {}
                }
                
                event_data_list.append(event_dict)
                
            except Exception as e:
                logging.error(f"Error processing event: {str(e)}")
                continue
        
        if not event_data_list:
            logging.info('No events to send.')
            return
        
        logging.info(f'Processing {len(event_data_list)} events from Event Hub')
        
        # Transform events for OCI (if needed)
        messages = transform_events_for_oci(event_data_list)
        
        # Send events to OCI Streaming in batches
        total_sent = 0
        total_failed = 0
        
        for i in range(0, len(messages), BATCH_SIZE):
            batch = messages[i:i + BATCH_SIZE]
            logging.info(f'Sending batch {i // BATCH_SIZE + 1} ({len(batch)} messages)')
            
            result = oci_client.send_batch(
                messages=batch,
                key=MESSAGE_KEY
            )
            
            total_sent += result["total_sent"]
            total_failed += result["total_failed"]
            
            if result["errors"]:
                for error in result["errors"]:
                    logging.warning(f"Batch send error: {error}")
        
        # Flush to ensure all messages are sent
        oci_client.flush()
        
        logging.info(
            f'Function finished. Successfully sent {total_sent} messages. '
            f'Failed: {total_failed}'
        )
        
    except Exception as e:
        logging.error(f'Error in main function: {str(e)}', exc_info=True)
        raise
    finally:
        # Clean up connections
        if 'oci_client' in locals():
            oci_client.close()


def transform_events_for_oci(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Transform Azure Event Hub events for OCI Streaming.
    
    This function can be customized to transform event data as needed.
    By default, it adds metadata and ensures proper formatting.
    
    Args:
        events: List of event records from Event Hub
    
    Returns:
        List of transformed event records ready for OCI
    """
    transformed = []
    
    for event in events:
        # Create a message with the event data
        # You can customize this transformation based on your needs
        message = {
            "source": "AzureEventHub",
            "event_data": event,
            "metadata": {
                "ingestion_time": None  # Will be set by OCI
            }
        }
        
        # Preserve original metadata if present
        if "_metadata" in event:
            message["metadata"]["eventhub_metadata"] = event["_metadata"]
        
        transformed.append(message)
    
    return transformed
