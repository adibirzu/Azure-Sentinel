# Azure Event Hub to OCI Streaming Function

This Azure Function sends logs from Azure Event Hub to Oracle Cloud Infrastructure (OCI) Streaming service using the Kafka protocol.

## Overview

This function reads events from Azure Event Hub (such as EntraID Audit logs) and sends them to OCI Streaming service using Kafka protocol. It:
1. Receives events from Azure Event Hub (triggered automatically)
2. Transforms the events as needed
3. Sends them to OCI Streaming service via Kafka protocol

## Architecture

The function follows a modular black box architecture:

- **`oci_kafka_client.py`**: Black box interface for OCI Streaming operations using Kafka protocol. Handles authentication, message formatting, and Kafka producer operations.
- **`eventhub_reader.py`**: Black box interface for reading events from Azure Event Hub. Handles Event Hub consumer operations.
- **`main.py`**: Main orchestrator that coordinates reading from Event Hub and sending to OCI.

Each module can be tested independently and replaced without affecting others.

## Prerequisites

- Azure subscription with:
  - Azure Event Hub namespace and Event Hub configured
  - EntraID diagnostic settings configured to send audit logs to Event Hub
- OCI tenancy with:
  - OCI Streaming service configured with Kafka protocol enabled
  - Stream Pool created
  - Stream created within the Stream Pool
  - OCI authentication token (AUTH_TOKEN)
- Azure Function App deployment permissions

## Configuration

### Environment Variables

The function requires the following environment variables:

#### Azure Event Hub Configuration
- `EventHubConnectionString`: Event Hub connection string (or use managed identity)
- `EventHubName`: Name of the Event Hub
- `EventHubFullyQualifiedNamespace`: Fully qualified namespace (if using managed identity)
- `EventHubConsumerGroup`: Consumer group name (default: `$Default`)
- `UseManagedIdentity`: Set to `true` to use managed identity instead of connection string

#### OCI Kafka Configuration
- `OCIKafkaBootstrapServers`: OCI Kafka bootstrap servers (comma-separated, e.g., `stream-pool.streaming.region.oci.oraclecloud.com:9092`)
- `OCIKafkaUsername`: OCI Kafka username (format: `oci4cca/user@domain.com/stream-pool-ocid`)
- `OCIKafkaPassword`: OCI authentication token (AUTH_TOKEN)
- `OCIKafkaTopic`: OCI Kafka topic name (stream name)

#### Optional Configuration
- `BatchSize`: Number of messages per batch (default: `100`)
- `MessageKey`: Optional message key for partitioning
- `MaxEventsPerExecution`: Maximum events to process per execution (default: `1000`)

## Setup Instructions

### Step 1: Set Up Azure Event Hub

Use the provided script to set up Event Hub:

```bash
./setup_eventhub.sh
```

Or manually:
1. Create Event Hub namespace
2. Create Event Hub (e.g., `entraidaudit`)
3. Get connection string from Shared Access Policies

### Step 2: Configure EntraID Diagnostic Settings

1. Go to Azure Portal > Microsoft Entra ID > Diagnostic settings
2. Add diagnostic setting
3. Select `AuditLogs` category
4. Select "Stream to an event hub"
5. Choose your Event Hub namespace and Event Hub name

### Step 3: Get OCI Kafka Configuration

1. Log in to OCI Console
2. Navigate to: Analytics & AI > Messaging > Streaming
3. Select your Stream Pool
4. Go to the "Kafka Connection Settings" tab
5. Copy the "Bootstrap Servers" value
6. Note your stream name (this is your topic name)

To get your authentication token:
```bash
oci iam auth-token create --user-id <user-ocid> --description 'Azure Function Token'
```

### Step 4: Test OCI Kafka Connection

Before deploying, test your OCI Kafka connection:

```bash
export OCI_KAFKA_BOOTSTRAP_SERVERS="your-bootstrap-servers"
export OCI_KAFKA_USERNAME="oci4cca/user@domain.com/stream-pool-ocid"
export OCI_KAFKA_PASSWORD="your-auth-token"
export OCI_KAFKA_TOPIC="your-stream-name"

python3 test_oci_kafka.py
```

### Step 5: Deploy Azure Function

1. Create an Azure Function App (Python 3.11, Linux)
2. Copy all Python files to the function app
3. Install dependencies from `requirements.txt`:
   ```
   azure-functions
   azure-eventhub>=5.11.0
   kafka-python>=2.0.2
   azure-identity>=1.15.0
   ```
4. Configure all environment variables in Function App settings
5. Deploy the function code

## Message Format

Messages sent to OCI Streaming are JSON objects with the following structure:

```json
{
  "source": "AzureEventHub",
  "event_data": {
    // Original event from Event Hub
  },
  "metadata": {
    "ingestion_time": null,
    "eventhub_metadata": {
      "partition_id": "0",
      "sequence_number": 12345,
      "offset": "12345",
      "enqueued_time": "2024-01-01T12:00:00Z",
      "properties": {}
    }
  }
}
```

## Testing

### Test OCI Kafka Connection

```bash
python3 test_oci_kafka.py
```

### Test Event Hub Reader

```python
from eventhub_reader import AzureEventHubReader

reader = AzureEventHubReader(
    connection_string="your-connection-string",
    eventhub_name="your-eventhub-name"
)
events = reader.read_batch(batch_size=10)
```

### Test OCI Kafka Client

```python
from oci_kafka_client import OCIKafkaClient

client = OCIKafkaClient(
    bootstrap_servers="your-bootstrap-servers",
    username="oci4cca/user@domain.com/stream-pool-ocid",
    password="your-auth-token",
    topic="your-stream-name"
)
client.send_message({"test": "message"})
```

## Monitoring

- Check Azure Function App logs for execution status
- Monitor Event Hub metrics for incoming events
- Monitor OCI Streaming metrics for message ingestion
- Review Application Insights for function performance

## Troubleshooting

### No events being processed
- Verify Event Hub has events (check Event Hub metrics)
- Check Event Hub connection string is correct
- Verify consumer group is correct
- Check function logs for errors

### OCI Kafka connection errors
- Verify bootstrap servers are correct (include port 9092)
- Check username format: `oci4cca/user@domain.com/stream-pool-ocid`
- Verify authentication token is valid and not expired
- Check topic name matches your stream name
- Verify network connectivity to OCI (check firewall rules)

### Authentication errors
- Verify OCI authentication token is correct
- Check token hasn't expired
- Ensure username format matches exactly

### Performance issues
- Adjust `BatchSize` based on message volume
- Increase `MaxEventsPerExecution` if needed
- Check Event Hub partition count
- Monitor OCI Streaming quotas and limits

## Related Documentation

- [OCI Streaming Kafka Documentation](https://docs.oracle.com/en-us/iaas/Content/Streaming/Tasks/streaming-kafka.htm)
- [Azure Event Hubs Documentation](https://learn.microsoft.com/en-us/azure/event-hubs/)
- [Azure Functions Event Hub Trigger](https://learn.microsoft.com/en-us/azure/azure-functions/functions-bindings-event-hubs-trigger)
- [Kafka Python Client](https://kafka-python.readthedocs.io/)
