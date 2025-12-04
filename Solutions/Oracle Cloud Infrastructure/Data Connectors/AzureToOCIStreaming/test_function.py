#!/usr/bin/env python3
"""
Test script for Azure to OCI Streaming function
This script can be used to test the function locally or validate the logic
"""

import json
import os
import sys
from unittest.mock import Mock, patch
import azure.functions as func

# Add the current directory to the path so we can import our modules
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from main import main
from oci_connector import OCIStreamingConnector


def test_main_function():
    """Test the main function with mock data"""

    # Mock request data
    test_logs = [
        {
            "timestamp": "2023-12-04T10:00:00Z",
            "level": "INFO",
            "message": "Test log message 1",
            "source": "TestSource"
        },
        {
            "timestamp": "2023-12-04T10:01:00Z",
            "level": "ERROR",
            "message": "Test error message",
            "source": "TestSource",
            "error_code": "500"
        }
    ]

    req_body = {"logs": test_logs}

    # Create mock HTTP request
    mock_req = Mock(spec=func.HttpRequest)
    mock_req.get_json.return_value = req_body

    # Mock environment variables for testing
    test_env = {
        'user': 'ocid1.user.oc1..test',
        'key_content': '-----BEGIN PRIVATE KEY-----\ntest-key\n-----END PRIVATE KEY-----',
        'fingerprint': '12:34:56:78:90:ab:cd:ef',
        'tenancy': 'ocid1.tenancy.oc1..test',
        'region': 'us-ashburn-1',
        'MessageEndpoint': 'https://test.streaming.oraclecloud.com',
        'StreamOcid': 'ocid1.stream.oc1..test'
    }

    # Patch environment variables and OCI calls
    with patch.dict(os.environ, test_env), \
         patch('oci.config.validate_config'), \
         patch('oci.streaming.StreamClient') as mock_stream_client, \
         patch('main.OCIStreamingConnector') as mock_connector:

        # Setup mocks
        mock_client_instance = Mock()
        mock_stream_client.return_value = mock_client_instance

        mock_connector_instance = Mock()
        mock_connector.return_value.__enter__ = Mock(return_value=mock_connector_instance)
        mock_connector.return_value.__exit__ = Mock(return_value=None)
        mock_connector_instance.send = Mock()
        mock_connector_instance.flush = Mock()
        mock_connector_instance.get_stats.return_value = {
            'success_count': 2,
            'error_count': 0,
            'total_processed': 2
        }

        # Call the function
        response = main(mock_req)

        # Validate response
        assert response.status_code == 200
        response_data = json.loads(response.get_body().decode())

        assert response_data['success'] == True
        assert response_data['logs_processed'] == 2
        assert response_data['logs_sent'] == 2
        assert response_data['errors'] == 0

        print("✅ Main function test passed!")


def test_oci_connector():
    """Test the OCI connector class"""

    # Mock OCI stream client
    mock_stream_client = Mock()

    # Mock put_messages response
    mock_response = Mock()
    mock_response.status = 200
    mock_response.data = Mock()
    mock_response.data.entries = []  # No individual errors
    mock_stream_client.put_messages.return_value = mock_response

    # Create connector
    connector = OCIStreamingConnector(mock_stream_client, "test-stream-ocid")

    # Test sending logs
    test_log = {
        "timestamp": "2023-12-04T10:00:00Z",
        "message": "Test message",
        "level": "INFO"
    }

    connector.send(test_log)

    # Flush to send
    success, error = connector.flush()

    # Verify
    assert success == 1
    assert error == 0
    assert connector.get_stats()['success_count'] == 1

    # Verify OCI API was called
    mock_stream_client.put_messages.assert_called_once()

    print("✅ OCI connector test passed!")


def test_error_handling():
    """Test error handling scenarios"""

    # Test with invalid JSON in request
    mock_req = Mock(spec=func.HttpRequest)
    mock_req.get_json.side_effect = ValueError("Invalid JSON")

    response = main(mock_req)
    assert response.status_code == 400

    # Test with missing logs
    mock_req.get_json.return_value = {}
    response = main(mock_req)
    assert response.status_code == 400

    print("✅ Error handling tests passed!")


if __name__ == "__main__":
    print("Running Azure to OCI Streaming function tests...")

    try:
        test_main_function()
        test_oci_connector()
        test_error_handling()

        print("\n🎉 All tests passed!")

    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
