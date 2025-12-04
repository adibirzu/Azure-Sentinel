"""
Azure Event Hub Reader Module

This module provides a black box interface for reading events from Azure Event Hub.
The implementation details are hidden behind a clean API that can be easily tested and replaced.
"""
import logging
import json
from typing import List, Dict, Any, Optional, Callable
from azure.eventhub import EventHubConsumerClient
from azure.eventhub.exceptions import EventHubError


class AzureEventHubReader:
    """
    Black box interface for reading events from Azure Event Hub.
    
    This class encapsulates all Event Hub operations, hiding implementation details
    from the calling code. The interface can be tested independently and the
    implementation can be replaced without affecting other modules.
    """
    
    def __init__(self, connection_string: Optional[str] = None, 
                 eventhub_name: Optional[str] = None,
                 consumer_group: str = "$Default",
                 fully_qualified_namespace: Optional[str] = None,
                 managed_identity: bool = False):
        """
        Initialize the Azure Event Hub reader.
        
        Args:
            connection_string: Event Hub connection string (if using connection string auth)
            eventhub_name: Name of the Event Hub (if using connection string)
            consumer_group: Consumer group name (default: $Default)
            fully_qualified_namespace: Fully qualified namespace (if using managed identity)
            managed_identity: Whether to use managed identity authentication
        """
        self.connection_string = connection_string
        self.eventhub_name = eventhub_name
        self.consumer_group = consumer_group
        self.fully_qualified_namespace = fully_qualified_namespace
        self.managed_identity = managed_identity
        self._client = None
    
    def _get_client(self) -> EventHubConsumerClient:
        """
        Get or create the Event Hub consumer client.
        Uses lazy initialization to ensure proper configuration.
        """
        if self._client is None:
            if self.managed_identity:
                # Use managed identity authentication
                from azure.identity import DefaultAzureCredential
                credential = DefaultAzureCredential()
                self._client = EventHubConsumerClient(
                    fully_qualified_namespace=self.fully_qualified_namespace,
                    eventhub_name=self.eventhub_name,
                    consumer_group=self.consumer_group,
                    credential=credential
                )
            else:
                # Use connection string authentication
                self._client = EventHubConsumerClient.from_connection_string(
                    conn_str=self.connection_string,
                    consumer_group=self.consumer_group,
                    eventhub_name=self.eventhub_name
                )
        return self._client
    
    def read_events(self, max_events: Optional[int] = None, 
                   timeout: float = 60.0) -> List[Dict[str, Any]]:
        """
        Read events from Event Hub using batch consumption.
        
        This method uses receive_batch() for efficient batch processing as recommended
        in the Azure Event Hubs documentation.
        Reference: https://learn.microsoft.com/en-us/python/api/overview/azure/eventhub-readme
        
        Args:
            max_events: Maximum number of events to read (None for no limit)
            timeout: Timeout in seconds for reading events
        
        Returns:
            List of event records as dictionaries
        
        Raises:
            Exception: If reading events fails
        """
        client = self._get_client()
        events = []
        
        def on_event_batch(partition_context, event_batch):
            """
            Callback function for processing a batch of events.
            This follows the pattern from Azure Event Hubs documentation.
            """
            try:
                for event in event_batch:
                    # Decode event body
                    event_data = event.body_as_str(encoding='UTF-8')
                    
                    # Try to parse as JSON
                    try:
                        event_dict = json.loads(event_data)
                    except json.JSONDecodeError:
                        # If not JSON, wrap in a dictionary
                        event_dict = {
                            "raw_data": event_data,
                            "content_type": "text/plain"
                        }
                    
                    # Add metadata
                    event_dict["_metadata"] = {
                        "partition_id": partition_context.partition_id,
                        "sequence_number": event.sequence_number,
                        "offset": event.offset,
                        "enqueued_time": event.enqueued_time_utc.isoformat() if event.enqueued_time_utc else None,
                        "properties": dict(event.properties) if event.properties else {}
                    }
                    
                    events.append(event_dict)
                
                # Update checkpoint after processing batch
                # Update with the last event in the batch
                if event_batch:
                    partition_context.update_checkpoint(event_batch[-1])
                    
            except Exception as e:
                logging.error(f"Error processing event batch: {str(e)}")
                raise
        
        def on_error(partition_context, error):
            """Callback function for handling errors."""
            logging.error(f"Event Hub error on partition {partition_context.partition_id}: {str(error)}")
            if isinstance(error, EventHubError):
                raise Exception(f"Event Hub error: {str(error)}")
        
        try:
            # Use receive_batch() for efficient batch consumption
            # This is the recommended approach per Azure Event Hubs documentation
            # Reference: https://learn.microsoft.com/en-us/python/api/overview/azure/eventhub-readme
            import threading
            import time
            
            stop_event = threading.Event()
            
            def receive_events():
                try:
                    # receive_batch() processes events in batches efficiently
                    # This is more efficient than processing events one by one
                    client.receive_batch(
                        on_event_batch=on_event_batch,
                        on_error=on_error,
                        starting_position="-1"  # Start from latest
                    )
                except Exception as e:
                    logging.error(f"Error in receive thread: {str(e)}")
                finally:
                    stop_event.set()
            
            # Start receiving in a separate thread
            receive_thread = threading.Thread(target=receive_events, daemon=True)
            receive_thread.start()
            
            # Wait for timeout or until we have enough events
            start_time = time.time()
            while (time.time() - start_time) < timeout:
                if max_events and len(events) >= max_events:
                    break
                if stop_event.wait(timeout=0.5):
                    break
            
            # Close the client to stop receiving
            client.close()
        
        except Exception as e:
            logging.error(f"Error reading from Event Hub: {str(e)}")
            raise Exception(f"Failed to read from Event Hub: {str(e)}") from e
        
        # Limit to max_events if specified
        if max_events and len(events) > max_events:
            events = events[:max_events]
        
        logging.info(f"Retrieved {len(events)} events from Azure Event Hub")
        return events
    
    def read_batch(self, batch_size: int = 100, timeout: float = 60.0) -> List[Dict[str, Any]]:
        """
        Read a batch of events from Event Hub.
        
        Convenience method that reads a specific number of events.
        
        Args:
            batch_size: Number of events to read
            timeout: Timeout in seconds
        
        Returns:
            List of event records
        """
        return self.read_events(max_events=batch_size, timeout=timeout)
    
    def close(self):
        """Close the Event Hub client connection."""
        if self._client:
            self._client.close()
            self._client = None

