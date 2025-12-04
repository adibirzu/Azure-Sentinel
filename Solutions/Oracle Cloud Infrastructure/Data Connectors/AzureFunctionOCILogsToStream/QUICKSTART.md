# Quick Start Guide: Event Hub to OCI Streaming

This guide will help you quickly set up the Azure Function to send EntraID Audit logs from Azure Event Hub to OCI Streaming.

## Prerequisites Check

- [ ] Azure subscription with appropriate permissions
- [ ] OCI tenancy with Streaming service configured
- [ ] Azure CLI installed and logged in
- [ ] OCI CLI installed and configured (optional, for getting bootstrap servers)

## Step 1: Get OCI Kafka Configuration

From your OCI configuration, you have:
- **Username**: `oci4cca/alexandru.birzu@oracle.com/ocid1.streampool.oc1.eu-frankfurt-1.amaaaaaattkvkkia4umiurekfvi5ovmwlirnrr2ccen7nrn3sziqynbbzcxa`
- **Password**: Your AUTH_TOKEN
- **Region**: `eu-frankfurt-1`
- **Stream Pool OCID**: `ocid1.streampool.oc1.eu-frankfurt-1.amaaaaaattkvkkia4umiurekfvi5ovmwlirnrr2ccen7nrn3sziqynbbzcxa`

### Get Bootstrap Servers

**Option 1: Using OCI Console**
1. Log in to OCI Console
2. Navigate to: Analytics & AI > Messaging > Streaming
3. Select your Stream Pool
4. Go to "Kafka Connection Settings" tab
5. Copy the "Bootstrap Servers" value

**Option 2: Using OCI CLI**
```bash
./get_oci_kafka_bootstrap.sh
```

**Option 3: Manual Construction**
The bootstrap server format is:
```
<stream-pool-name>.streaming.<region>.oci.oraclecloud.com:9092
```

For your region (`eu-frankfurt-1`), it would be:
```
<stream-pool-name>.streaming.eu-frankfurt-1.oci.oraclecloud.com:9092
```

### Get Stream Name (Topic Name)

1. In OCI Console, go to your Stream Pool
2. Find the Stream you want to use
3. Note the Stream name - this is your Kafka topic name

## Step 2: Set Up Azure Event Hub

Run the setup script:
```bash
./setup_eventhub.sh
```

Or manually:
```bash
# Create resource group
az group create --name sentinel-oci-rg --location westeurope

# Create Event Hub namespace
az eventhubs namespace create \
  --resource-group sentinel-oci-rg \
  --name sentinel-oci-eh-ns \
  --location westeurope \
  --sku Standard

# Create Event Hub
az eventhubs eventhub create \
  --resource-group sentinel-oci-rg \
  --namespace-name sentinel-oci-eh-ns \
  --name entraidaudit \
  --partition-count 4 \
  --message-retention 1

# Get connection string
az eventhubs namespace authorization-rule keys list \
  --resource-group sentinel-oci-rg \
  --namespace-name sentinel-oci-eh-ns \
  --name RootManageSharedAccessKey \
  --query primaryConnectionString -o tsv
```

## Step 3: Configure EntraID Diagnostic Settings

Send EntraID Audit logs to your Event Hub:

```bash
# Get your Event Hub resource ID
EVENTHUB_ID=$(az eventhubs eventhub show \
  --resource-group sentinel-oci-rg \
  --namespace-name sentinel-oci-eh-ns \
  --name entraidaudit \
  --query id -o tsv)

# Get EntraID tenant ID
TENANT_ID=$(az account show --query tenantId -o tsv)

# Create diagnostic setting (requires EntraID permissions)
az monitor diagnostic-settings create \
  --name "EntraID-AuditLogs-to-EventHub" \
  --resource "/providers/Microsoft.aadiam/diagnosticSettings/auditLogs" \
  --event-hub "$EVENTHUB_ID" \
  --event-hub-rule "RootManageSharedAccessKey" \
  --logs '[{"category":"AuditLogs","enabled":true}]'
```

**Note**: You may need to do this through Azure Portal if you don't have the required permissions:
1. Go to Azure Portal > Microsoft Entra ID > Diagnostic settings
2. Add diagnostic setting
3. Select "AuditLogs" category
4. Select "Stream to an event hub"
5. Choose your Event Hub namespace and Event Hub name

## Step 4: Test OCI Kafka Connection

Before deploying, test your OCI connection:

```bash
export OCI_KAFKA_BOOTSTRAP_SERVERS="your-bootstrap-servers:9092"
export OCI_KAFKA_USERNAME="oci4cca/alexandru.birzu@oracle.com/ocid1.streampool.oc1.eu-frankfurt-1.amaaaaaattkvkkia4umiurekfvi5ovmwlirnrr2ccen7nrn3sziqynbbzcxa"
export OCI_KAFKA_PASSWORD="your-auth-token"
export OCI_KAFKA_TOPIC="your-stream-name"

python3 test_oci_kafka.py
```

## Step 5: Deploy Azure Function

### Using ARM Template

```bash
az deployment group create \
  --resource-group sentinel-oci-rg \
  --template-file azuredeploy_EventHubToOCI_Kafka_FunctionApp.json \
  --parameters \
    FunctionName=EventHubToOCI \
    EventHubConnectionString="your-connection-string" \
    EventHubName="entraidaudit" \
    EventHubConsumerGroup="$Default" \
    OCIKafkaBootstrapServers="your-bootstrap-servers:9092" \
    OCIKafkaUsername="oci4cca/alexandru.birzu@oracle.com/ocid1.streampool.oc1.eu-frankfurt-1.amaaaaaattkvkkia4umiurekfvi5ovmwlirnrr2ccen7nrn3sziqynbbzcxa" \
    OCIKafkaPassword="your-auth-token" \
    OCIKafkaTopic="your-stream-name" \
    BatchSize=100
```

### Manual Deployment

1. Create Function App:
```bash
az functionapp create \
  --resource-group sentinel-oci-rg \
  --consumption-plan-location westeurope \
  --runtime python \
  --runtime-version 3.11 \
  --functions-version 4 \
  --name eventhub-to-oci-$(date +%s) \
  --storage-account <storage-account-name>
```

2. Configure App Settings:
```bash
az functionapp config appsettings set \
  --resource-group sentinel-oci-rg \
  --name <function-app-name> \
  --settings \
    EventHubConnectionString="your-connection-string" \
    EventHubName="entraidaudit" \
    EventHubConsumerGroup="$Default" \
    OCIKafkaBootstrapServers="your-bootstrap-servers:9092" \
    OCIKafkaUsername="oci4cca/alexandru.birzu@oracle.com/ocid1.streampool.oc1.eu-frankfurt-1.amaaaaaattkvkkia4umiurekfvi5ovmwlirnrr2ccen7nrn3sziqynbbzcxa" \
    OCIKafkaPassword="your-auth-token" \
    OCIKafkaTopic="your-stream-name" \
    BatchSize=100
```

3. Deploy function code (zip and deploy via Azure Portal or CLI)

## Step 6: Verify

1. Check Function App logs:
```bash
az functionapp log tail \
  --resource-group sentinel-oci-rg \
  --name <function-app-name>
```

2. Send a test event to Event Hub:
```bash
az eventhubs eventhub send \
  --resource-group sentinel-oci-rg \
  --namespace-name sentinel-oci-eh-ns \
  --name entraidaudit \
  --message "Test message"
```

3. Check OCI Streaming for the message

## Troubleshooting

### Function not receiving events
- Check Event Hub has events (use Azure Portal metrics)
- Verify connection string is correct
- Check consumer group name

### OCI connection errors
- Verify bootstrap servers include port `:9092`
- Check username format matches exactly
- Verify authentication token is valid
- Test connection using `test_oci_kafka.py`

### No logs in OCI
- Check Function App logs for errors
- Verify topic name matches stream name
- Check OCI Streaming metrics

## Next Steps

- Monitor Function App performance
- Adjust batch size based on volume
- Set up alerts for failures
- Configure retention policies

