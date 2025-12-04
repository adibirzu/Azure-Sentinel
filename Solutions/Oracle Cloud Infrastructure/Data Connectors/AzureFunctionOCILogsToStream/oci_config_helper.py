"""
OCI Configuration Helper Module

This module provides utilities for parsing and validating OCI configuration.
It's a separate module to keep configuration concerns isolated.
"""
import os
import re
import logging
from typing import Dict, Optional


def parse_key(key_input: str) -> str:
    """
    Parse and format OCI private key from input string.
    
    This function handles various key formats and ensures proper formatting
    for the OCI SDK.
    
    Args:
        key_input: Raw key content as string
    
    Returns:
        Properly formatted key string
    
    Raises:
        Exception: If the key cannot be parsed
    """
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
    except Exception as e:
        raise Exception(f'Error while reading private key: {str(e)}')
    return res


def get_oci_config() -> Dict[str, str]:
    """
    Get OCI configuration from environment variables.
    
    This function reads all required OCI configuration values from environment
    variables and returns them as a dictionary suitable for OCI SDK.
    
    Returns:
        Dictionary containing OCI configuration:
        - user: OCI user OCID
        - key_content: Parsed private key content
        - pass_phrase: Optional passphrase for encrypted keys
        - fingerprint: Key fingerprint
        - tenancy: OCI tenancy OCID
        - region: OCI region identifier
    
    Raises:
        Exception: If required environment variables are missing
    """
    required_vars = ['user', 'key_content', 'fingerprint', 'tenancy', 'region']
    missing_vars = [var for var in required_vars if not os.environ.get(var)]
    
    if missing_vars:
        raise Exception(f'Missing required environment variables: {", ".join(missing_vars)}')
    
    config = {
        "user": os.environ['user'],
        "key_content": parse_key(os.environ['key_content']),
        "pass_phrase": os.environ.get('pass_phrase', ''),
        "fingerprint": os.environ['fingerprint'],
        "tenancy": os.environ['tenancy'],
        "region": os.environ['region']
    }
    
    return config

