"""
OCI Streaming Client Module

This module provides a black box interface for sending messages to OCI Streaming service.
The implementation details are hidden behind a clean API that can be easily tested and replaced.
"""
import json
import logging
import base64
from typing import List, Dict, Any, Optional
import oci


class OCIStreamingClient:
    """
    Black box interface for OCI Streaming service.
    
    This class encapsulates all OCI Streaming operations, hiding implementation details
    from the calling code. The interface can be tested independently and the implementation
    can be replaced without affecting other modules.
    """
    
    def __init__(self, config: Dict[str, str], message_endpoint: str, stream_ocid: str):
        """
        Initialize the OCI Streaming client.
        
        Args:
            config: OCI configuration dictionary containing:
                - user: OCI user OCID
                - key_content: Private key content
                - pass_phrase: Optional passphrase for encrypted keys
                - fingerprint: Key fingerprint
                - tenancy: OCI tenancy OCID
                - region: OCI region identifier
            message_endpoint: OCI Streaming service endpoint URL
            stream_ocid: OCID of the target stream
        """
        self.message_endpoint = message_endpoint
        self.stream_ocid = stream_ocid
        self._client = None
        self._config = config
        
    def _get_client(self) -> oci.streaming.StreamClient:
        """
        Get or create the OCI Stream client.
        Uses lazy initialization to ensure config is validated first.
        """
        if self._client is None:
            oci_config = oci.config.validate_config(self._config)
            self._client = oci.streaming.StreamClient(oci_config, service_endpoint=self.message_endpoint)
        return self._client
    
    def send_messages(self, messages: List[Dict[str, Any]], partition: Optional[str] = None) -> Dict[str, Any]:
        """
        Send messages to OCI Streaming service.
        
        This is the main public interface for sending messages. The implementation
        details of how messages are formatted and sent are hidden.
        
        Args:
            messages: List of message dictionaries to send. Each message should contain
                     the data to be sent. The data will be JSON-encoded and base64-encoded.
            partition: Optional partition key. If not provided, OCI will distribute messages.
        
        Returns:
            Dictionary containing the response from OCI, including:
            - entries: List of successfully sent message entries
            - failures: List of any failures (if any)
        
        Raises:
            Exception: If the request fails or returns an error status
        """
        if not messages:
            logging.warning("No messages to send")
            return {"entries": [], "failures": []}
        
        client = self._get_client()
        
        # Prepare messages for OCI Streaming API
        # OCI PutMessages expects messages in a specific format:
        # Each message needs a 'value' field containing base64-encoded JSON
        put_messages_details = oci.streaming.models.PutMessagesDetails()
        entries = []
        
        for message in messages:
            # Convert message to JSON string, then base64 encode
            message_json = json.dumps(message, ensure_ascii=False)
            message_bytes = message_json.encode('utf-8')
            message_b64 = base64.b64encode(message_bytes).decode('utf-8')
            
            # Create message entry
            entry = oci.streaming.models.PutMessagesDetailsEntry(
                value=message_b64,
                partition=partition
            )
            entries.append(entry)
        
        put_messages_details.messages = entries
        
        try:
            # Send messages to OCI Streaming
            response = client.put_messages(
                stream_id=self.stream_ocid,
                put_messages_details=put_messages_details,
                retry_strategy=oci.retry.DEFAULT_RETRY_STRATEGY
            )
            
            # Process response
            result = {
                "entries": [],
                "failures": []
            }
            
            if response.data:
                # Extract successful entries
                if hasattr(response.data, 'entries') and response.data.entries:
                    for entry in response.data.entries:
                        result["entries"].append({
                            "partition": entry.partition if hasattr(entry, 'partition') else None,
                            "offset": entry.offset if hasattr(entry, 'offset') else None
                        })
                
                # Extract failures if any
                if hasattr(response.data, 'failures') and response.data.failures:
                    for failure in response.data.failures:
                        result["failures"].append({
                            "partition": failure.partition if hasattr(failure, 'partition') else None,
                            "error": failure.error if hasattr(failure, 'error') else None,
                            "message": failure.message if hasattr(failure, 'message') else None
                        })
            
            logging.info(f"Successfully sent {len(result['entries'])} messages to OCI Streaming")
            if result["failures"]:
                logging.warning(f"Failed to send {len(result['failures'])} messages: {result['failures']}")
            
            return result
            
        except Exception as e:
            logging.error(f"Error sending messages to OCI Streaming: {str(e)}")
            raise Exception(f"Failed to send messages to OCI Streaming: {str(e)}") from e
    
    def send_batch(self, messages: List[Dict[str, Any]], batch_size: int = 100, partition: Optional[str] = None) -> Dict[str, Any]:
        """
        Send messages in batches to handle large volumes.
        
        This method automatically splits large message lists into smaller batches
        to avoid exceeding OCI API limits.
        
        Args:
            messages: List of messages to send
            batch_size: Maximum number of messages per batch (default: 100)
            partition: Optional partition key
        
        Returns:
            Aggregated results from all batches
        """
        total_entries = []
        total_failures = []
        
        # Split messages into batches
        for i in range(0, len(messages), batch_size):
            batch = messages[i:i + batch_size]
            logging.info(f"Sending batch {i // batch_size + 1} ({len(batch)} messages)")
            
            try:
                result = self.send_messages(batch, partition=partition)
                total_entries.extend(result.get("entries", []))
                total_failures.extend(result.get("failures", []))
            except Exception as e:
                logging.error(f"Error sending batch {i // batch_size + 1}: {str(e)}")
                # Continue with next batch even if one fails
                continue
        
        return {
            "entries": total_entries,
            "failures": total_failures,
            "total_sent": len(total_entries),
            "total_failed": len(total_failures)
        }

