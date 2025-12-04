"""
OCI Kafka Client Module

This module provides a black box interface for sending messages to OCI Streaming service
using the Kafka protocol. The implementation details are hidden behind a clean API that
can be easily tested and replaced.
"""
import json
import logging
from typing import List, Dict, Any, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError


class OCIKafkaClient:
    """
    Black box interface for OCI Streaming service using Kafka protocol.
    
    This class encapsulates all Kafka operations for OCI Streaming, hiding
    implementation details from the calling code. The interface can be tested
    independently and the implementation can be replaced without affecting other modules.
    """
    
    def __init__(self, bootstrap_servers: str, username: str, password: str,
                 topic: str, security_protocol: str = "SASL_SSL",
                 sasl_mechanism: str = "PLAIN"):
        """
        Initialize the OCI Kafka client.
        
        Args:
            bootstrap_servers: OCI Streaming Kafka bootstrap servers (comma-separated)
            username: OCI Streaming username (format: oci4cca/user@domain.com/stream-pool-ocid)
            password: OCI Streaming authentication token
            topic: Kafka topic name (stream name)
            security_protocol: Security protocol (default: SASL_SSL)
            sasl_mechanism: SASL mechanism (default: PLAIN)
        """
        self.bootstrap_servers = bootstrap_servers
        self.username = username
        self.password = password
        self.topic = topic
        self.security_protocol = security_protocol
        self.sasl_mechanism = sasl_mechanism
        self._producer = None
    
    def _get_producer(self) -> KafkaProducer:
        """
        Get or create the Kafka producer.
        Uses lazy initialization to ensure proper configuration.
        """
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers.split(','),
                security_protocol=self.security_protocol,
                sasl_mechanism=self.sasl_mechanism,
                sasl_plain_username=self.username,
                sasl_plain_password=self.password,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                # Additional configuration for reliability
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,
                max_in_flight_requests_per_connection=1,
                enable_idempotence=True
            )
        return self._producer
    
    def send_message(self, message: Dict[str, Any], key: Optional[str] = None) -> None:
        """
        Send a single message to OCI Streaming.
        
        This is the main public interface for sending messages. The implementation
        details of Kafka operations are hidden.
        
        Args:
            message: Message dictionary to send (will be JSON-encoded)
            key: Optional message key for partitioning
        
        Raises:
            Exception: If sending the message fails
        """
        producer = self._get_producer()
        
        try:
            # Send message to Kafka topic
            future = producer.send(
                topic=self.topic,
                value=message,
                key=key
            )
            
            # Wait for the message to be sent (with timeout)
            record_metadata = future.get(timeout=10)
            
            logging.debug(
                f"Message sent to topic={record_metadata.topic}, "
                f"partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}"
            )
            
        except KafkaError as e:
            logging.error(f"Kafka error sending message: {str(e)}")
            raise Exception(f"Failed to send message to OCI Streaming: {str(e)}") from e
        except Exception as e:
            logging.error(f"Error sending message: {str(e)}")
            raise Exception(f"Failed to send message to OCI Streaming: {str(e)}") from e
    
    def send_batch(self, messages: List[Dict[str, Any]], 
                   key: Optional[str] = None) -> Dict[str, Any]:
        """
        Send multiple messages to OCI Streaming in a batch.
        
        This method sends messages asynchronously and waits for all to complete.
        
        Args:
            messages: List of message dictionaries to send
            key: Optional message key for partitioning (applied to all messages)
        
        Returns:
            Dictionary containing:
            - total_sent: Number of successfully sent messages
            - total_failed: Number of failed messages
            - errors: List of error messages (if any)
        """
        if not messages:
            logging.warning("No messages to send")
            return {"total_sent": 0, "total_failed": 0, "errors": []}
        
        producer = self._get_producer()
        futures = []
        errors = []
        
        # Send all messages
        for i, message in enumerate(messages):
            try:
                future = producer.send(
                    topic=self.topic,
                    value=message,
                    key=key
                )
                futures.append((i, future))
            except Exception as e:
                logging.error(f"Error queuing message {i}: {str(e)}")
                errors.append(f"Message {i}: {str(e)}")
        
        # Wait for all messages to be sent
        successful = 0
        for i, future in futures:
            try:
                record_metadata = future.get(timeout=30)
                successful += 1
                logging.debug(
                    f"Message {i} sent to topic={record_metadata.topic}, "
                    f"partition={record_metadata.partition}, "
                    f"offset={record_metadata.offset}"
                )
            except Exception as e:
                error_msg = f"Message {i}: {str(e)}"
                logging.error(f"Error sending message {i}: {error_msg}")
                errors.append(error_msg)
        
        result = {
            "total_sent": successful,
            "total_failed": len(errors),
            "errors": errors
        }
        
        logging.info(
            f"Batch send completed. Successfully sent {successful} messages. "
            f"Failed: {len(errors)}"
        )
        
        if errors:
            logging.warning(f"Errors during batch send: {errors}")
        
        return result
    
    def flush(self):
        """Flush all pending messages to ensure they are sent."""
        if self._producer:
            self._producer.flush()
    
    def close(self):
        """Close the Kafka producer connection."""
        if self._producer:
            self._producer.flush()
            self._producer.close()
            self._producer = None

