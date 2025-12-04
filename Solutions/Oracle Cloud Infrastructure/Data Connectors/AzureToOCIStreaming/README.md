# Azure to OCI Streaming Function

This Azure Function sends logs from Azure to Oracle Cloud Infrastructure (OCI) Streaming service using the PutMessages REST API.

## Overview

The function provides a reverse data flow compared to the existing OCI-to-Azure function:
- **Existing function**: Pulls logs from OCI Streaming and sends them to Azure Sentinel
- **This function**: Receives logs from Azure sources and sends them to OCI Streaming

## Architecture

```
Azure Source → HTTP Request → Azure Function → OCI PutMessages API → OCI Streaming
```

## Function Details

### Trigger
- **Type**: HTTP Trigger
- **Method**: POST
- **Route**: `/logs`
- **Authentication**: Function key required

### Input Format
The function expects a JSON payload with a `logs` array:

```json
{
    "logs": [
        {
            "timestamp": "2023-12-04T10:00:00Z",
            "level": "INFO",
            "message": "Sample log message",
            "source": "AzureService"
        },
        {
            "timestamp": "2023-12-04T10:01:00Z",
            "level": "ERROR",
            "message": "Error occurred",
            "source": "AzureService",
            "error_code": "500"
        }
    ]
}
```

### Output Format
The function returns a JSON response with processing statistics:

```json
{
    "success": true,
    "logs_processed": 2,
    "logs_sent": 2,
    "errors": 0,
    "message": "Successfully sent 2 logs to OCI Streaming"
}
```

## Configuration

### Environment Variables

| Variable | Description | Required |
|----------|-------------|----------|
| `user` | OCI user OCID | Yes |
| `key_content` | OCI private key content | Yes |
| `pass_phrase` | Private key passphrase (if encrypted) | No |
| `fingerprint` | OCI API key fingerprint | Yes |
| `tenancy` | OCI tenancy OCID | Yes |
| `region` | OCI region | Yes |
| `MessageEndpoint` | OCI Streaming messages endpoint | Yes |
| `StreamOcid` | OCI Stream OCID | Yes |
| `MaxBatchSize` | Maximum messages per batch (1-1000) | No (default: 100) |
| `MaxBatchBytes` | Maximum batch size in bytes | No (default: 1MB) |

## Deployment

### Prerequisites

1. **OCI Credentials**: Generate API signing keys following [OCI documentation](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/apisigningkey.htm)

2. **OCI Stream**: Create a stream in OCI Streaming service

3. **Azure Resources**: Resource group and Log Analytics workspace for Application Insights

### Using ARM Template

1. Deploy the ARM template `azuredeploy_Azure_to_OCI_logs_FunctionApp.json`

2. Provide the required parameters during deployment

3. After deployment, note the Function App URL and function key

### Manual Deployment

1. Create an Azure Function App with Python runtime
2. Upload the function code files
3. Configure environment variables
4. Deploy and test

## Usage Examples

### Send Logs via cURL

```bash
curl -X POST \
  "https://your-function.azurewebsites.net/api/logs" \
  -H "x-functions-key: your-function-key" \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "timestamp": "2023-12-04T10:00:00Z",
        "message": "Test log entry",
        "level": "INFO"
      }
    ]
  }'
```

### Send Logs via PowerShell

```powershell
$uri = "https://your-function.azurewebsites.net/api/logs"
$headers = @{
    "x-functions-key" = "your-function-key"
    "Content-Type" = "application/json"
}

$body = @{
    logs = @(
        @{
            timestamp = "2023-12-04T10:00:00Z"
            message = "Test log entry from PowerShell"
            level = "INFO"
            source = "PowerShellScript"
        }
    )
} | ConvertTo-Json

Invoke-RestMethod -Uri $uri -Method Post -Headers $headers -Body $body
```

### Integration with Azure Monitor

Configure Azure Monitor diagnostic settings to send logs to this function:

1. Go to Azure Monitor → Diagnostics settings
2. Select a resource (e.g., Azure VM, App Service)
3. Add diagnostic setting
4. Choose logs to export
5. Select "Stream to an event hub" or use Log Analytics with custom webhook
6. Configure webhook URL to point to this function

### Integration with Logic Apps

Create an Azure Logic App that:
1. Triggers on schedule or events
2. Retrieves logs from Azure services
3. Calls this function via HTTP action
4. Handles responses and errors

## Monitoring

### Application Insights

The function integrates with Azure Application Insights for monitoring:
- Request/response metrics
- Performance data
- Error tracking
- Custom telemetry

### Logs

Function logs are available in:
- Azure Function App logs
- Application Insights
- Azure Monitor

## Error Handling

The function implements comprehensive error handling:

- **Authentication errors**: Invalid OCI credentials
- **Network errors**: Connection issues with OCI
- **Rate limiting**: Automatic retry with exponential backoff
- **Batch failures**: Partial success handling
- **Timeout protection**: Function execution time limits

## Batch Processing

Logs are automatically batched for optimal performance:

- **Size limits**: Respects OCI's 1MB message limit
- **Count limits**: Configurable batch sizes
- **Auto-flush**: Sends batches when limits are reached
- **Context manager**: Ensures all messages are sent

## Security Considerations

1. **Authentication**: Use function keys for API access
2. **HTTPS Only**: Function configured for HTTPS traffic only
3. **Private Keys**: Store OCI private keys securely in Key Vault
4. **Network Security**: Configure VNet integration if needed
5. **Access Control**: Limit function permissions to minimum required

## Troubleshooting

### Common Issues

1. **401 Unauthorized**: Check OCI credentials and permissions
2. **403 Forbidden**: Verify stream exists and user has write permissions
3. **413 Payload Too Large**: Reduce batch size or individual message sizes
4. **429 Too Many Requests**: Implement backoff in calling applications
5. **500 Internal Server Error**: Check function logs and OCI service status

### Debugging

1. Enable Application Insights for detailed telemetry
2. Check Azure Function logs for immediate errors
3. Monitor OCI Streaming console for message ingestion
4. Use test payloads to isolate issues

## Performance Tuning

### Configuration Parameters

- `MaxBatchSize`: Balance between latency and throughput
- `MaxBatchBytes`: Stay under OCI limits while maximizing efficiency
- Function App scaling: Configure based on expected load

### Scaling Considerations

- **Consumption Plan**: Auto-scaling based on load
- **Premium Plan**: Predictable performance for high throughput
- **Dedicated Plan**: Maximum control and performance

## Cost Considerations

- **Azure Functions**: Pay per execution and compute time
- **OCI Streaming**: Charged per GB ingested and retained
- **Application Insights**: Minimal cost for monitoring
- **Network**: Data transfer costs between Azure and OCI

## Support

For issues related to:
- **Azure Functions**: Azure support channels
- **OCI Streaming**: Oracle Cloud support
- **Integration**: Check function logs and documentation
