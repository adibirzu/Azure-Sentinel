import json
import oci
import os
import logging
import re
import time
import azure.functions as func
from .oci_connector import OCIStreamingConnector

logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.ERROR)

# OCI Configuration
MessageEndpoint = os.environ['MessageEndpoint']
StreamOcid = os.environ['StreamOcid']

# Batch configuration
MAX_BATCH_SIZE = int(os.getenv('MaxBatchSize', 100))
MAX_BATCH_BYTES = int(os.getenv('MaxBatchBytes', 1024 * 1024))  # 1MB
MAX_SCRIPT_EXEC_TIME_MINUTES = 5

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Azure Function to send logs from Azure to OCI Streaming service
    """
    logging.info('Azure-to-OCI Streaming function started.')

    start_ts = int(time.time())

    try:
        # Get configuration
        config = get_config()
        oci.config.validate_config(config)

        # Initialize OCI Stream Client
        stream_client = oci.streaming.StreamClient(config, service_endpoint=MessageEndpoint)

        # Get logs from request body
        req_body = req.get_json()
        logs = req_body.get('logs', [])

        if not logs:
            return func.HttpResponse(
                json.dumps({"error": "No logs provided in request body"}),
                status_code=400,
                mimetype="application/json"
            )

        # Send logs to OCI Streaming
        success_count, error_count = send_logs_to_oci(stream_client, StreamOcid, logs, start_ts)

        response_body = {
            "success": True,
            "logs_processed": len(logs),
            "logs_sent": success_count,
            "errors": error_count,
            "message": f"Successfully sent {success_count} logs to OCI Streaming"
        }

        if error_count > 0:
            response_body["message"] += f", {error_count} logs failed"

        return func.HttpResponse(
            json.dumps(response_body),
            status_code=200 if error_count == 0 else 207,  # 207 for partial success
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f'Function error: {str(e)}')
        return func.HttpResponse(
            json.dumps({"error": str(e)}),
            status_code=500,
            mimetype="application/json"
        )


def parse_key(key_input):
    """Parse private key from string format"""
    try:
        begin_line = re.search(r'-----BEGIN [A-Z ]+-----', key_input).group()
        key_input = key_input.replace(begin_line, '')
        end_line = re.search(r'-----END [A-Z ]+-----', key_input).group()
        key_input = key_input.replace(end_line, '')

        encr_lines = ''
        proc_type_line = re.search(r'Proc-Type: [^ ]+', key_input)
        if proc_type_line:
            proc_type_line = proc_type_line.group()
            dec_info_line = re.search(r'DEK-Info: [^ ]+', key_input).group()
            encr_lines += proc_type_line + '\n'
            encr_lines += dec_info_line + '\n'
            key_input = key_input.replace(proc_type_line, '')
            key_input = key_input.replace(dec_info_line, '')

        body = key_input.strip().replace(' ', '\n')
        res = ''
        res += begin_line + '\n'
        if encr_lines:
            res += encr_lines + '\n'
        res += body + '\n'
        res += end_line
    except Exception:
        raise Exception('Error while reading private key.')
    return res


def get_config():
    """Get OCI configuration from environment variables"""
    config = {
        "user": os.environ['user'],
        "key_content": parse_key(os.environ['key_content']),
        "pass_phrase": os.environ.get('pass_phrase', ''),
        "fingerprint": os.environ['fingerprint'],
        "tenancy": os.environ['tenancy'],
        "region": os.environ['region']
    }
    return config


def send_logs_to_oci(stream_client, stream_id, logs, start_ts):
    """
    Send logs to OCI Streaming using the OCI connector
    Returns (success_count, error_count)
    """
    with OCIStreamingConnector(stream_client, stream_id, MAX_BATCH_SIZE, MAX_BATCH_BYTES) as connector:
        for log_entry in logs:
            connector.send(log_entry)

            # Check if we're running too long
            if check_if_script_runs_too_long(start_ts):
                logging.warning('Function is running too long. Stopping processing.')
                break

        # Final flush is handled by context manager
        stats = connector.get_stats()
        return stats['success_count'], stats['error_count']




def check_if_script_runs_too_long(start_ts):
    """Check if function has been running too long"""
    now = int(time.time())
    duration = now - start_ts
    max_duration = int(MAX_SCRIPT_EXEC_TIME_MINUTES * 60 * 0.85)
    return duration > max_duration
