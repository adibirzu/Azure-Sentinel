import json
import oci
import logging
import time
from base64 import b64encode
from typing import List, Dict, Any, Tuple


class OCIStreamingConnector:
    """
    Connector for sending logs to OCI Streaming service
    """

    def __init__(self, stream_client: oci.streaming.StreamClient, stream_id: str,
                 batch_size: int = 100, max_batch_bytes: int = 1024 * 1024):
        """
        Initialize OCI Streaming connector

        Args:
            stream_client: OCI StreamClient instance
            stream_id: OCID of the target stream
            batch_size: Maximum number of messages per batch
            max_batch_bytes: Maximum batch size in bytes (OCI limit is 1MB)
        """
        self.stream_client = stream_client
        self.stream_id = stream_id
        self.batch_size = batch_size
        self.max_batch_bytes = max_batch_bytes
        self._queue = []
        self._current_batch_bytes = 0
        self.success_count = 0
        self.error_count = 0

    def send(self, log_entry: Dict[str, Any]) -> None:
        """
        Add a log entry to the queue for batching

        Args:
            log_entry: Log entry to send
        """
        log_size = len(json.dumps(log_entry).encode('utf-8'))
        self._queue.append((log_entry, log_size))
        self._current_batch_bytes += log_size

        # Auto-flush if batch limits reached
        if len(self._queue) >= self.batch_size or self._current_batch_bytes >= self.max_batch_bytes:
            self.flush()

    def flush(self) -> Tuple[int, int]:
        """
        Send all queued messages to OCI Streaming

        Returns:
            Tuple of (success_count, error_count) for this flush operation
        """
        if not self._queue:
            return 0, 0

        batch_success = 0
        batch_error = 0

        try:
            # Create message entries
            messages = []
            for log_entry, _ in self._queue:
                # Convert log entry to JSON string and encode as base64
                log_json = json.dumps(log_entry)
                log_b64 = b64encode(log_json.encode('utf-8')).decode('utf-8')

                # Create message entry (key can be None for auto-assignment)
                message_entry = oci.streaming.models.PutMessagesDetailsEntry(
                    key=None,  # Let OCI assign partition
                    value=log_b64
                )
                messages.append(message_entry)

            # Create put messages details
            put_details = oci.streaming.models.PutMessagesDetails(messages=messages)

            # Send batch to OCI Streaming with retry
            response = self._send_with_retry(put_details)

            if response and response.status == 200:
                # Check individual message results if available
                if hasattr(response.data, 'entries') and response.data.entries:
                    for entry in response.data.entries:
                        if hasattr(entry, 'error') and entry.error:
                            batch_error += 1
                        else:
                            batch_success += 1
                else:
                    # Assume all succeeded if no detailed response
                    batch_success = len(messages)

                logging.info(f'Successfully sent batch of {batch_success} messages to OCI Streaming')
            else:
                batch_error = len(messages)
                logging.error(f'Failed to send batch: HTTP {response.status if response else "Unknown"}')

        except Exception as e:
            batch_error = len(self._queue)
            logging.error(f'Error sending batch to OCI Streaming: {str(e)}')

        # Update counters
        self.success_count += batch_success
        self.error_count += batch_error

        # Clear queue
        self._queue.clear()
        self._current_batch_bytes = 0

        return batch_success, batch_error

    def _send_with_retry(self, put_details: oci.streaming.models.PutMessagesDetails,
                        max_retries: int = 3) -> oci.response.Response:
        """
        Send messages with retry logic

        Args:
            put_details: PutMessagesDetails to send
            max_retries: Maximum number of retry attempts

        Returns:
            OCI Response object
        """
        last_exception = None

        for attempt in range(max_retries):
            try:
                response = self.stream_client.put_messages(
                    self.stream_id,
                    put_details,
                    retry_strategy=oci.retry.DEFAULT_RETRY_STRATEGY
                )
                return response

            except Exception as e:
                last_exception = e
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt  # Exponential backoff
                    logging.warning(f'Attempt {attempt + 1} failed, retrying in {wait_time}s: {str(e)}')
                    time.sleep(wait_time)
                else:
                    logging.error(f'All {max_retries} attempts failed. Last error: {str(e)}')

        raise last_exception

    def get_stats(self) -> Dict[str, int]:
        """
        Get sending statistics

        Returns:
            Dictionary with success_count and error_count
        """
        return {
            'success_count': self.success_count,
            'error_count': self.error_count,
            'total_processed': self.success_count + self.error_count
        }

    def is_empty(self) -> bool:
        """
        Check if queue is empty

        Returns:
            True if no messages in queue
        """
        return len(self._queue) == 0

    def __enter__(self):
        """Context manager entry"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit - ensure all messages are sent"""
        if self._queue:
            self.flush()
