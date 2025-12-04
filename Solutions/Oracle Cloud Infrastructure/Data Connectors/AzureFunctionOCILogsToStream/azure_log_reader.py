"""
Azure Log Reader Module

This module provides a black box interface for reading logs from Azure Log Analytics.
The implementation details are hidden behind a clean API that can be easily tested and replaced.
"""
import logging
import requests
import json
import hashlib
import hmac
import base64
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional


class AzureLogAnalyticsReader:
    """
    Black box interface for reading logs from Azure Log Analytics.
    
    This class encapsulates all Azure Log Analytics query operations, hiding
    implementation details from the calling code. The interface can be tested
    independently and the implementation can be replaced without affecting other modules.
    """
    
    def __init__(self, workspace_id: str, shared_key: str, log_analytics_uri: Optional[str] = None):
        """
        Initialize the Azure Log Analytics reader.
        
        Args:
            workspace_id: Azure Log Analytics workspace ID
            shared_key: Azure Log Analytics shared key for authentication
            log_analytics_uri: Optional custom Log Analytics URI. If not provided,
                             will be constructed from workspace_id
        """
        self.workspace_id = workspace_id
        self.shared_key = shared_key
        
        if log_analytics_uri:
            self.log_analytics_uri = log_analytics_uri
        else:
            self.log_analytics_uri = f'https://{workspace_id}.ods.opinsights.azure.com'
    
    def _build_signature(self, date: str, content_length: int, method: str, content_type: str, resource: str) -> str:
        """
        Build the authorization signature for Azure Log Analytics API.
        
        This is an internal method that handles the authentication details.
        """
        x_headers = 'x-ms-date:' + date
        string_to_hash = method + "\n" + str(content_length) + "\n" + content_type + "\n" + x_headers + "\n" + resource
        bytes_to_hash = bytes(string_to_hash, encoding="utf-8")
        decoded_key = base64.b64decode(self.shared_key)
        encoded_hash = base64.b64encode(hmac.new(decoded_key, bytes_to_hash, digestmod=hashlib.sha256).digest()).decode()
        authorization = f"SharedKey {self.workspace_id}:{encoded_hash}"
        return authorization
    
    def query_logs(self, query: str, timespan: Optional[timedelta] = None) -> List[Dict[str, Any]]:
        """
        Query logs from Azure Log Analytics.
        
        This is the main public interface for reading logs. The implementation
        details of authentication and API calls are hidden.
        
        Args:
            query: KQL query string to execute
            timespan: Optional time range for the query. If not provided, defaults to last 1 hour.
        
        Returns:
            List of log records as dictionaries
        
        Raises:
            Exception: If the query fails or returns an error
        """
        if timespan is None:
            timespan = timedelta(hours=1)
        
        method = 'POST'
        content_type = 'application/json'
        resource = '/api/query'
        rfc1123date = datetime.utcnow().strftime('%a, %d %b %Y %H:%M:%S GMT')
        
        # Build query body for Azure Monitor Query API
        # Calculate timespan end (now) and start (now - timespan)
        end_time = datetime.utcnow()
        start_time = end_time - timespan
        
        query_body = {
            "query": query,
            "timespan": f"{start_time.isoformat()}/{end_time.isoformat()}"
        }
        
        body = json.dumps(query_body)
        content_length = len(body)
        signature = self._build_signature(rfc1123date, content_length, method, content_type, resource)
        uri = f"{self.log_analytics_uri}{resource}?api-version=2021-05-01-preview"
        
        headers = {
            'content-type': content_type,
            'Authorization': signature,
            'x-ms-date': rfc1123date
        }
        
        try:
            response = requests.post(uri, data=body, headers=headers, timeout=30)
            
            if not (200 <= response.status_code < 300):
                error_msg = f"Azure Log Analytics query failed with status {response.status_code}: {response.text}"
                logging.error(error_msg)
                raise Exception(error_msg)
            
            result = response.json()
            
            # Extract tables and rows from response
            # Azure Monitor Query API returns data in 'tables' array
            logs = []
            if 'tables' in result:
                for table in result['tables']:
                    if 'rows' in table:
                        columns = [col['name'] for col in table.get('columns', [])]
                        for row in table['rows']:
                            log_entry = dict(zip(columns, row))
                            logs.append(log_entry)
            elif 'data' in result:
                # Handle alternative response format
                if 'tables' in result['data']:
                    for table in result['data']['tables']:
                        if 'rows' in table:
                            columns = [col['name'] for col in table.get('columns', [])]
                            for row in table['rows']:
                                log_entry = dict(zip(columns, row))
                                logs.append(log_entry)
            
            logging.info(f"Retrieved {len(logs)} log entries from Azure Log Analytics")
            return logs
            
        except requests.exceptions.RequestException as e:
            logging.error(f"Network error querying Azure Log Analytics: {str(e)}")
            raise Exception(f"Failed to query Azure Log Analytics: {str(e)}") from e
        except json.JSONDecodeError as e:
            logging.error(f"Invalid JSON response from Azure Log Analytics: {str(e)}")
            raise Exception(f"Invalid response from Azure Log Analytics: {str(e)}") from e
    
    
    def query_table(self, table_name: str, timespan: Optional[timedelta] = None, 
                   filter_query: Optional[str] = None, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        Query a specific table from Azure Log Analytics.
        
        This is a convenience method that builds a KQL query for a specific table.
        
        Args:
            table_name: Name of the table to query
            timespan: Optional time range for the query
            filter_query: Optional additional KQL filter to apply
            limit: Optional limit on number of results
        
        Returns:
            List of log records from the specified table
        """
        query = f"{table_name}"
        
        if filter_query:
            query += f" | where {filter_query}"
        
        query += " | sort by TimeGenerated desc"
        
        if limit:
            query += f" | take {limit}"
        
        return self.query_logs(query, timespan=timespan)

