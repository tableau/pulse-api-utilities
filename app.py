from flask import Flask, render_template, request, jsonify, Response, stream_with_context
import requests
import json
import xml.etree.ElementTree as ET
import re
import traceback
import copy
import csv
import io
import os
import zipfile
import base64
from urllib.parse import urlparse, quote
from typing import List, Dict, Optional
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

# Tableau Hyper API
try:
    from tableauhyperapi import HyperProcess, Connection, TableDefinition, SqlType, Telemetry, Inserter, CreateMode, TableName
    HYPER_AVAILABLE = True
except ImportError:
    HYPER_AVAILABLE = False
    print("WARNING: tableauhyperapi not installed. Hyper extract generation will be disabled.")

# Create Flask application instance
app = Flask(__name__)

# Constants
API_VERSION = "3.24"
REQUEST_TIMEOUT = 20  # Timeout for API requests in seconds
_FLUSH_PAD = 4096  # Pad NDJSON lines to this size to force gunicorn buffer flush

def _ndjson_line(obj):
    """Serialize obj to a newline-terminated JSON line padded to flush gunicorn's output buffer."""
    line = json.dumps(obj)
    if len(line) < _FLUSH_PAD:
        line = line + ' ' * (_FLUSH_PAD - len(line))
    return line + '\n'

# ------------------------------
# Sign in helpers (from original CLI script)
# ------------------------------
def sign_in_rest(host, site_content_url, username=None, password=None, pat_name=None, pat_secret=None):
    """Sign in to Tableau Server using REST API"""
    url = f"{host}/api/{API_VERSION}/auth/signin"
    if pat_name and pat_secret:
        payload = {
            "credentials": {
                "personalAccessTokenName": pat_name, 
                "personalAccessTokenSecret": pat_secret, 
                "site": {"contentUrl": site_content_url}
            }
        }
    else:
        payload = {
            "credentials": {
                "name": username, 
                "password": password, 
                "site": {"contentUrl": site_content_url}
            }
        }
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    r = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    data = r.json()["credentials"]
    return data["token"], data["site"]["id"], data["user"]["id"]

def force_sign_out(host, token=None):
    """Sign out from Tableau Server"""
    if token:
        url = f"{host}/api/{API_VERSION}/auth/signout"
        headers = {"X-Tableau-Auth": token}
        try:
            requests.post(url, headers=headers, timeout=REQUEST_TIMEOUT)
            return True
        except Exception:
            return False
    return False

# ------------------------------
# Datasource lookup
# ------------------------------
def get_datasource_id_rest(host, token, site_id, datasource_name):
    """Get datasource ID by name, paginating through all results"""
    headers = {"X-Tableau-Auth": token, "Accept": "application/json"}
    page_size = 100
    page_number = 1
    all_datasources = []
    while True:
        url = f"{host}/api/{API_VERSION}/sites/{site_id}/datasources?pageSize={page_size}&pageNumber={page_number}"
        r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        body = r.json()
        ds_list = body.get("datasources", {}).get("datasource", [])
        all_datasources.extend(ds_list)
        pagination = body.get("datasources", {}).get("pagination", {})
        total = int(pagination.get("totalAvailable", 0))
        if page_number * page_size >= total or not ds_list:
            break
        page_number += 1
    # exact match first, then case-insensitive fallback
    for ds in all_datasources:
        if ds["name"] == datasource_name:
            return ds["id"]
    for ds in all_datasources:
        if ds["name"].lower() == datasource_name.lower():
            return ds["id"]
    available = ', '.join(sorted(ds['name'] for ds in all_datasources)) or '(none)'
    raise ValueError(f"Datasource '{datasource_name}' not found. Available: {available}")

def get_all_datasources_rest(host, token, site_id, api_version):
    """Get all datasources on the site and return ID-to-name mapping"""
    url = f"{host}/api/{api_version}/sites/{site_id}/datasources?pageSize=1000"
    headers = {"X-Tableau-Auth": token, "Accept": "application/json"}
    
    try:
        r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        ds_list = r.json().get("datasources", {}).get("datasource", [])
        
        # Build ID to name mapping
        datasource_map = {}
        for ds in ds_list:
            ds_id = ds.get("id")
            ds_name = ds.get("name", "Unnamed Datasource")
            if ds_id:
                datasource_map[ds_id] = ds_name
        
        return {'success': True, 'datasources': datasource_map}
    except Exception as e:
        return {'success': False, 'error': f"Error getting datasources: {str(e)}"}

# ------------------------------
# Pulse API: definitions/metrics
# ------------------------------
def get_pulse_definition(host, definition_id, token):
    """Get pulse definition by ID"""
    url = f"{host}/api/-/pulse/definitions/{definition_id}"
    headers = {"X-Tableau-Auth": token}
    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()["definition"]

def create_pulse_definition(host, pulse_token, definition_payload):
    """Create new pulse definition"""
    url = f"{host}/api/-/pulse/definitions"
    headers = {"Content-Type": "application/json", "X-Tableau-Auth": pulse_token}
    r = requests.post(url, headers=headers, json=definition_payload, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()

# ------------------------------
# Build payload for destination site
# ------------------------------
def build_definition_payload(definition_a, datasource_id_b, id_remap=None):
    """Build definition payload for destination site.

    id_remap: optional dict mapping old definition IDs to new ones, used to
    rewrite correlation_candidate_definition_ids after a restore.
    """
    original_spec = definition_a.get("specification", {})
    spec = {}

    if "basic_specification" in original_spec:
        spec["basic_specification"] = original_spec["basic_specification"]
        spec["is_running_total"] = original_spec.get("is_running_total", False)
    elif "viz_state_specification" in original_spec:
        viz_spec = original_spec["viz_state_specification"].copy()
        if isinstance(viz_spec.get("viz_state_string"), dict):
            viz_spec["viz_state_string"] = json.dumps(viz_spec["viz_state_string"])
        spec["viz_state_specification"] = viz_spec
        spec["is_running_total"] = original_spec.get("is_running_total", False)
    else:
        raise ValueError("No recognizable specification in source definition")

    spec["datasource"] = {"id": datasource_id_b}

    comparisons = definition_a.get("comparisons", {}).get("comparisons", [])
    clean_comparisons = []
    for comp in comparisons:
        clean_comp = comp.copy()
        if "index" in clean_comp:
            clean_comp["index"] = int(clean_comp["index"])
        clean_comparisons.append(clean_comp)

    # extension_options, representation_options, insights_options are top-level
    # on the definition object, not inside specification
    ext_opts = definition_a.get("extension_options", {})

    # Remap correlation IDs to destination IDs; drop any not yet mapped
    raw_corr_ids = ext_opts.get("correlation_candidate_definition_ids", [])
    if id_remap is not None:
        corr_ids = [id_remap[old] for old in raw_corr_ids if old in id_remap]
    else:
        corr_ids = []  # omit stale source IDs when no remap is available

    payload = {
        "name": definition_a["metadata"]["name"],
        "specification": spec,
        "extension_options": {
            "allowed_dimensions": ext_opts.get("allowed_dimensions", []),
            "allowed_granularities": ext_opts.get("allowed_granularities", []),
            "offset_from_today": ext_opts.get("offset_from_today", 0),
            "correlation_candidate_definition_ids": corr_ids,
            "use_dynamic_offset": ext_opts.get("use_dynamic_offset", False),
        },
        "representation_options": definition_a.get("representation_options", {"type": "NUMBER_FORMAT_TYPE_NUMBER", "sentiment_type": "SENTIMENT_TYPE_NONE"}),
        "insights_options": definition_a.get("insights_options", {"show_insights": True, "settings": []}),
        "comparisons": {"comparisons": clean_comparisons},
        "datasource_goals": definition_a.get("datasource_goals", []),
        "related_links": definition_a.get("metadata", {}).get("related_links", []),
        "certification": {"is_certified": False}
    }

    return payload

# ------------------------------
# Definition selection helper
# ------------------------------
def get_definitions_to_copy(host, token, datasource_id, choice):
    """Get definition IDs to copy based on choice"""
    if choice.lower() == "all":
        url = f"{host}/api/-/pulse/definitions?page_size=1000"
        headers = {"X-Tableau-Auth": token}
        r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        body = r.json()
        all_defs = body.get("metric_definitions") or body.get("definitions") or []
        defs_for_ds = [
            d.get("metadata", {}).get("id")
            for d in all_defs
            if d.get("specification", {}).get("datasource", {}).get("id") == datasource_id
               and d.get("metadata", {}).get("id")
        ]
        return defs_for_ds
    else:
        return [d.strip() for d in choice.split(",") if d.strip()]

# ------------------------------
# Backup / Restore helpers
# ------------------------------

def parse_tableau_datasource_url(input_str):
    """Parse a Tableau browser URL and return server, site, and datasource ID.

    Handles URLs like:
    https://server/#/site/mysite/datasources/12345/connections
    Returns a dict with keys: server_url, site_content_url, datasource_id
    or None if the input is not a recognisable Tableau URL.
    """
    match = re.search(r'(https://[^/#]+)/#/site/([^/]+)/datasources/([^/]+)', input_str)
    if match:
        return {
            'server_url': match.group(1),
            'site_content_url': match.group(2),
            'datasource_id': match.group(3)
        }
    return None

def get_datasource_details_by_name(host, token, site_id, datasource_input):
    """Get full datasource details by name, LUID, or browser URL.

    Accepts:
    - A plain datasource name (exact or case-insensitive match)
    - A LUID (UUID format, e.g. ae82635e-246b-4a25-8c2b-f3b0d9d2440d) from the info panel
    - A full Tableau browser URL (server and site are informational only; LUID is preferred)
    """
    headers = {"X-Tableau-Auth": token, "Accept": "application/json"}

    # If input is a UUID (LUID), query the REST API directly — most reliable
    uuid_pattern = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$', re.IGNORECASE)
    if uuid_pattern.match(datasource_input.strip()):
        r = requests.get(
            f"{host}/api/{API_VERSION}/sites/{site_id}/datasources/{datasource_input.strip()}",
            headers=headers, timeout=REQUEST_TIMEOUT
        )
        r.raise_for_status()
        return r.json().get("datasource", {})

    # If input looks like a browser URL, note that the numeric ID in the URL is NOT the LUID
    parsed = parse_tableau_datasource_url(datasource_input)
    if parsed:
        raise ValueError(
            "Browser URLs contain a numeric content ID, not the LUID used by the REST API. "
            "Please use the datasource LUID instead: open the datasource in Tableau Cloud, "
            "click the ⓘ info icon, and copy the ID shown there (UUID format)."
        )

    # Plain name lookup — fetch full list
    r = requests.get(f"{host}/api/{API_VERSION}/sites/{site_id}/datasources",
                     headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    ds_list = r.json().get("datasources", {}).get("datasource", [])

    # Collect all matches (exact first, then case-insensitive)
    exact = [ds for ds in ds_list if ds["name"] == datasource_input]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        dupes = ', '.join(f'"{d["name"]}" (project: {d.get("project", {}).get("name", "?")}, ID: {d["id"]})' for d in exact)
        raise ValueError(
            f"Multiple datasources named '{datasource_input}' found: {dupes}. "
            f"Paste the browser URL instead to identify the exact one."
        )

    ci = [ds for ds in ds_list if ds["name"].lower() == datasource_input.lower()]
    if len(ci) == 1:
        return ci[0]
    if len(ci) > 1:
        dupes = ', '.join(f'"{d["name"]}" (project: {d.get("project", {}).get("name", "?")})' for d in ci)
        raise ValueError(
            f"Multiple datasources matched '{datasource_input}': {dupes}. "
            f"Paste the browser URL instead to identify the exact one."
        )

    raise ValueError(
        f"Datasource '{datasource_input}' not found. "
        f"Available: {', '.join(d['name'] for d in ds_list[:20])}"
    )

def download_datasource_tdsx(host, token, site_id, datasource_id):
    """Download a datasource file from Tableau Cloud/Server"""
    url = f"{host}/api/{API_VERSION}/sites/{site_id}/datasources/{datasource_id}/content"
    headers = {"X-Tableau-Auth": token}
    r = requests.get(url, headers=headers, timeout=120)
    r.raise_for_status()
    return r.content

def get_project_id_by_name(server_url, site_id, auth_token, project_name):
    """Look up a project ID by name, with case-insensitive fallback"""
    url = f"{server_url}/api/{API_VERSION}/sites/{site_id}/projects?pageSize=1000"
    headers = {"X-Tableau-Auth": auth_token}
    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    data = ET.fromstring(r.content)
    ns = {'t': 'http://tableau.com/api'}
    for project in data.findall('.//t:project', ns):
        if project.get('name') == project_name:
            return project.get('id')
    for project in data.findall('.//t:project', ns):
        if project.get('name', '').lower().strip() == project_name.lower().strip():
            return project.get('id')
    all_names = [p.get('name') for p in data.findall('.//t:project', ns)]
    raise ValueError(f"Project '{project_name}' not found. Available: {', '.join(all_names[:20])}")

def get_or_create_project(server_url, site_id, auth_token, project_name):
    """Return (project_id, created) — looks up project by name, creates it if not found."""
    try:
        return get_project_id_by_name(server_url, site_id, auth_token, project_name), False
    except ValueError:
        url = f"{server_url}/api/{API_VERSION}/sites/{site_id}/projects"
        headers = {"X-Tableau-Auth": auth_token, "Content-Type": "application/json", "Accept": "application/json"}
        r = requests.post(url, json={"project": {"name": project_name}}, headers=headers, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        return r.json()["project"]["id"], True

def publish_datasource_file(server_url, site_id, auth_token, project_id, datasource_name, file_data, filename):
    """Publish a datasource file (.tdsx/.tds/.hyper) to Tableau Cloud/Server"""
    publish_url = f"{server_url}/api/{API_VERSION}/sites/{site_id}/datasources?overwrite=true"
    xml_payload = f"""<?xml version='1.0' encoding='UTF-8'?>
<tsRequest>
    <datasource name='{datasource_name}'>
        <project id='{project_id}' />
    </datasource>
</tsRequest>"""
    boundary = '----WebKitFormBoundary7MA4YWxkTrZu0gW'
    body_parts = []
    body_parts.append(f'--{boundary}'.encode())
    body_parts.append(b'Content-Disposition: form-data; name="request_payload"')
    body_parts.append(b'Content-Type: text/xml')
    body_parts.append(b'')
    body_parts.append(xml_payload.encode('utf-8'))
    body_parts.append(f'--{boundary}'.encode())
    body_parts.append(f'Content-Disposition: form-data; name="tableau_datasource"; filename="{filename}"'.encode())
    body_parts.append(b'Content-Type: application/octet-stream')
    body_parts.append(b'')
    body_parts.append(file_data)
    body_parts.append(f'--{boundary}--'.encode())
    body = b'\r\n'.join(body_parts)
    headers = {
        'X-Tableau-Auth': auth_token,
        'Content-Type': f'multipart/mixed; boundary={boundary}'
    }
    r = requests.post(publish_url, data=body, headers=headers, verify=True, timeout=120)
    if r.status_code in [200, 201]:
        response_data = ET.fromstring(r.content)
        ns = {'t': 'http://tableau.com/api'}
        datasource = response_data.find('.//t:datasource', ns)
        if datasource is not None:
            ds_id = datasource.get('id')
            web_url_elem = datasource.find('.//t:webpageUrl', ns)
            web_url = web_url_elem.text if web_url_elem is not None else None
            return {'success': True, 'datasource_id': ds_id, 'web_url': web_url}
    return {'success': False, 'error': f'Publish failed: {r.status_code} - {r.text}'}

# ------------------------------
# Bulk Manage Followers Functions
# ------------------------------

def sign_in_rest_xml(server, site, auth_type, username=None, password=None, pat_name=None, pat_token=None):
    """XML-based sign in for bulk followers functionality"""
    url = f"{server}/api/{API_VERSION}/auth/signin"
    headers = {"Content-Type": "application/xml"}
    
    if auth_type == "password":
        xml_payload = f"""
        <tsRequest>
            <credentials name="{username}" password="{password}">
                <site contentUrl="{site}" />
            </credentials>
        </tsRequest>
        """
    elif auth_type == "pat":
        xml_payload = f"""
        <tsRequest>
            <credentials personalAccessTokenName="{pat_name}" personalAccessTokenSecret="{pat_token}">
                <site contentUrl="{site}" />
            </credentials>
        </tsRequest>
        """
    else:
        raise ValueError("Unknown auth_type")

    r = requests.post(url, data=xml_payload.encode("utf-8"), headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()

    # Parse XML to get token and site_id
    root = ET.fromstring(r.text)
    token = root.find(".//{http://tableau.com/api}credentials").attrib["token"]
    site_id = root.find(".//{http://tableau.com/api}site").attrib["id"]
    return token, site_id

def get_user_id_by_email(server, token, site_id, email):
    """Get user ID by email address"""
    url = f"{server}/api/{API_VERSION}/sites/{site_id}/users"
    headers = {"X-Tableau-Auth": token}

    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()

    root = ET.fromstring(r.text)
    users = root.findall(".//{http://tableau.com/api}user")
    for user in users:
        if user.attrib["name"].lower() == email.lower():
            return user.attrib["id"]
    raise ValueError(f"User {email} not found on site.")

def get_metric_followers(pulse_server, pulse_token, metric_id):
    """Get existing followers for a metric"""
    url = f"{pulse_server}/api/-/pulse/subscriptions?metric_id={metric_id}&page_size=1000"
    headers = {"X-Tableau-Auth": pulse_token}

    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    data = r.json()

    # Extract user IDs from subscriptions
    return [s["follower"]["user_id"] for s in data.get("subscriptions", [])]

def batch_create_subscriptions(pulse_server, pulse_token, metric_id, user_ids):
    """Add multiple followers to a metric using batchCreate endpoint"""
    if not user_ids:
        return {"success": True, "message": f"⚠ No new followers to add for metric {metric_id}"}
    
    # Use the exact payload format that works
    payload = {
        "metric_id": metric_id,
        "followers": [{"user_id": uid} for uid in user_ids]
    }
    
    url = f"{pulse_server}/api/-/pulse/subscriptions:batchCreate"
    headers = {"X-Tableau-Auth": pulse_token, "Content-Type": "application/json"}

    try:
        r = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        return {"success": True, "message": f"✅ Added {len(user_ids)} followers to metric {metric_id}"}
    except requests.exceptions.HTTPError as e:
        # If batch create fails, provide detailed error info
        error_details = ""
        if hasattr(e, 'response') and e.response:
            try:
                error_details = f" - Response: {e.response.text}"
            except:
                error_details = f" - Status: {e.response.status_code}"
        
        return {"success": False, "message": f"❌ Failed to add followers to metric {metric_id}: {str(e)}{error_details}"}

def remove_followers(pulse_server, pulse_token, metric_id, user_ids_to_remove):
    """Remove users from a Pulse metric"""
    headers = {"X-Tableau-Auth": pulse_token}
    url = f"{pulse_server}/api/-/pulse/subscriptions?metric_id={metric_id}&page_size=1000"

    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    data = r.json()

    subscriptions = data.get("subscriptions", [])
    removed_count = 0

    for sub in subscriptions:
        sub_id = sub["id"]
        follower_id = sub["follower"]["user_id"]
        if follower_id in user_ids_to_remove:
            delete_url = f"{pulse_server}/api/-/pulse/subscriptions/{sub_id}"
            del_resp = requests.delete(delete_url, headers=headers, timeout=REQUEST_TIMEOUT)
            if del_resp.status_code == 204:
                removed_count += 1

    return {"success": True, "message": f"✅ Removed {removed_count} followers from metric {metric_id}"}

# ------------------------------
# Swap Datasources Functions  
# ------------------------------

def get_pulse_definition_for_swap(host, definition_id, token):
    """Get pulse definition for datasource swapping"""
    url = f"{host}/api/-/pulse/definitions/{definition_id}"
    headers = {"X-Tableau-Auth": token}
    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()["definition"]

def create_pulse_definition_for_swap(host, token, definition_payload):
    """Create pulse definition for datasource swapping"""
    url = f"{host}/api/-/pulse/definitions"
    headers = {"X-Tableau-Auth": token, "Content-Type": "application/json"}
    r = requests.post(url, headers=headers, json=definition_payload, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()["definition"]

def get_metrics_for_definition_swap(host, definition_id, token):
    """Get metrics for a definition during datasource swap"""
    url = f"{host}/api/-/pulse/definitions/{definition_id}/metrics"
    headers = {"X-Tableau-Auth": token}
    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json().get("metrics", [])

def create_metric_for_swap(host, definition_id, metric_payload, token):
    """Create metric during datasource swap"""
    url = f"{host}/api/-/pulse/metrics:getOrCreate"
    headers = {
        "X-Tableau-Auth": token,
        "Content-Type": "application/json"
    }

    payload = metric_payload.copy()
    payload["definition_id"] = definition_id

    r = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()

def get_subscriptions_for_swap(host, metric_id, token):
    """Get subscriptions for metric during datasource swap"""
    url = f"{host}/api/-/pulse/subscriptions?page_size=1000&metric_id={metric_id}"
    headers = {"X-Tableau-Auth": token, "Content-Type": "application/json"}    
    r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json().get("subscriptions", [])

def add_follower_for_swap(host, metric_id, user_id, token):
    """Add follower during datasource swap"""
    url = f"{host}/api/-/pulse/subscriptions"
    headers = {"X-Tableau-Auth": token, "Content-Type": "application/json"}    
    payload = {"metric_id": metric_id, "follower": {"user_id": user_id}}
    r = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()
    return r.json()

def remove_subscription_for_swap(host, subscription_id, token):
    """Remove subscription during datasource swap"""
    url = f"{host}/api/-/pulse/subscriptions/{subscription_id}"
    headers = {"X-Tableau-Auth": token, "Content-Type": "application/json"}    
    r = requests.delete(url, headers=headers, timeout=REQUEST_TIMEOUT)
    r.raise_for_status()

def build_definition_payload_for_swap(definition_a, datasource_id):
    """Build definition payload for datasource swap"""
    spec = definition_a.get("specification", {})
    spec["datasource"] = {"id": datasource_id}

    payload = {
        "name": definition_a["metadata"]["name"] + "_copy",
        "specification": spec,
        "extension_options": definition_a.get("extension_options", {}),
        "representation_options": definition_a.get("representation_options", {}),
        "insights_options": definition_a.get("insights_options", {}),
        "comparisons": definition_a.get("comparisons", {}),
        "datasource_goals": definition_a.get("datasource_goals", []),
        "related_links": definition_a.get("related_links", []),
        "certification": {"is_certified": False}
    }
    return payload

# ------------------------------
# Check Certified Metrics Functions
# ------------------------------

def get_all_groups_rest(server_url, auth_token, site_id, api_version):
    """Get all groups on the site."""
    groups_url = f"{server_url}/api/{api_version}/sites/{site_id}/groups"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    try:
        response = requests.get(groups_url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code != 200:
            return {'success': False, 'error': f"Failed to get groups. Status: {response.status_code}"}
        
        groups_data = response.json()
        groups = groups_data.get('groups', {}).get('group', [])
        
        # Handle single group response
        if isinstance(groups, dict):
            groups = [groups]
        
        group_list = []
        for group in groups:
            group_list.append({
                'id': group.get('id', ''),
                'name': group.get('name', ''),
                'domain': group.get('domain', {}).get('name', 'Local') if group.get('domain') else 'Local'
            })
        
        return {'success': True, 'groups': group_list}
        
    except Exception as e:
        return {'success': False, 'error': f"Error getting groups: {str(e)}"}

def get_users_in_group_rest(server_url, auth_token, site_id, group_id, api_version):
    """Get all users in a specific group."""
    users_url = f"{server_url}/api/{api_version}/sites/{site_id}/groups/{group_id}/users"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    try:
        response = requests.get(users_url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code != 200:
            return {'success': False, 'error': f"Failed to get users. Status: {response.status_code}"}
        
        users_data = response.json()
        users = users_data.get('users', {}).get('user', [])
        
        # Handle single user response
        if isinstance(users, dict):
            users = [users]
        
        user_list = []
        for user in users:
            user_list.append({
                'id': user.get('id', ''),
                'name': user.get('name', ''),
                'email': user.get('email', ''),
                'site_role': user.get('siteRole', ''),
                'full_name': user.get('fullName', '')
            })
        
        return {'success': True, 'users': user_list}
        
    except Exception as e:
        return {'success': False, 'error': f"Error getting users: {str(e)}"}

def get_metric_definitions_rest(server_url, auth_token):
    """Get all metric definitions including certification status."""
    endpoint = f"{server_url}/api/-/pulse/definitions?page_size=1000"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    try:
        response = requests.get(endpoint, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code == 200:
            response_data = response.json()
            
            # Log pagination info if present
            total = response_data.get('total_available') or response_data.get('total')
            if total:
                print(f"DEBUG: Definitions API returned {total} total definitions available")
            
            return parse_metric_definitions(response_data)
        else:
            return {'success': False, 'error': f"Failed to get definitions. Status: {response.status_code}"}
            
    except Exception as e:
        return {'success': False, 'error': f"Error getting definitions: {str(e)}"}

def parse_metric_definitions(data):
    """Parse metric definitions response."""
    try:
        definitions = []
        certified_count = 0
        
        # Extract metric definitions from response
        metric_definitions = []
        if 'metric_definitions' in data:
            metric_definitions = data['metric_definitions']
        elif 'definitions' in data:
            metric_definitions = data['definitions']
        elif 'metricDefinitions' in data:
            metric_definitions = data['metricDefinitions']
        elif isinstance(data, list):
            metric_definitions = data
        
        for definition in metric_definitions:
            # Extract certification information
            certification = definition.get('certification', {})
            is_certified = certification.get('is_certified', False)
            
            if is_certified:
                certified_count += 1
            
            # Extract metadata for easy access
            metadata = definition.get('metadata', {})
            
            # Keep the full definition structure but flatten key fields for easy access
            definition_with_cert = definition.copy()
            definition_with_cert['id'] = metadata.get('id', '')
            definition_with_cert['name'] = metadata.get('name', '')
            definition_with_cert['certified'] = is_certified
            
            # Also add extracted certification details for easy access
            definition_with_cert['certification_note'] = certification.get('note', '')
            definition_with_cert['certified_by'] = certification.get('modified_by', 'Unknown')
            definition_with_cert['certified_at'] = certification.get('modified_at', '')
            definition_with_cert['certified_by_luid'] = certification.get('modified_by', '')
            
            definitions.append(definition_with_cert)
        
        print(f"DEBUG: Parsed {len(definitions)} definitions from API response")
        
        return {
            'success': True,
            'total_definitions': len(definitions),
            'certified_count': certified_count,
            'uncertified_count': len(definitions) - certified_count,
            'definitions': definitions
        }
        
    except Exception as e:
        return {'success': False, 'error': f"Error parsing definitions: {str(e)}"}

def remove_certification_rest(server_url, auth_token, definition_id):
    """Remove certification from a metric definition."""
    update_url = f"{server_url}/api/-/pulse/definitions/{definition_id}"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    request_body = {
        "certification": {
            "is_certified": False
        }
    }
    
    try:
        response = requests.patch(update_url, headers=headers, json=request_body, verify=True)
        
        if response.status_code == 200:
            return {'success': True}
        else:
            return {'success': False, 'error': f"Failed to remove certification. Status: {response.status_code}"}
            
    except Exception as e:
        return {'success': False, 'error': f"Error removing certification: {str(e)}"}

# ------------------------------
# Bulk Create Scoped Metrics Functions
# ------------------------------

def get_metric_details_rest(server_url, auth_token, metric_id):
    """Get details of a specific metric."""
    url = f"{server_url}/api/-/pulse/metrics/{metric_id}"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    try:
        response = requests.get(url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code == 200:
            return {'success': True, 'metric': response.json().get('metric', {})}
        else:
            return {'success': False, 'error': f"Failed to get metric. Status: {response.status_code}"}
            
    except Exception as e:
        return {'success': False, 'error': f"Error getting metric: {str(e)}"}

def get_all_metrics_for_definition_rest(server_url, auth_token, definition_id, exclude_metrics_without_followers=True):
    """Get all metrics for a specific definition, handling pagination.
    
    Args:
        server_url: The Tableau server URL
        auth_token: The authentication token
        definition_id: The pulse definition ID
        exclude_metrics_without_followers: If True (default), excludes metrics with no followers.
                                           Set to False to include all metrics.
    """
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    all_metrics = []
    page_token = None
    page_count = 0
    page_size = 30  # Match Pulse UI page size
    
    print(f"[Metrics Fetch] Starting to retrieve metrics for definition {definition_id}")
    print(f"[Metrics Fetch] Page size: {page_size}, exclude_metrics_without_followers: {exclude_metrics_without_followers}")
    
    try:
        while True:
            # Build URL with pagination
            url = f"{server_url}/api/-/pulse/definitions/{definition_id}/metrics?page_size={page_size}&exclude_metrics_without_followers={str(exclude_metrics_without_followers).lower()}"
            if page_token:
                url += f"&page_token={page_token}"
            
            page_count += 1
            print(f"[Metrics Fetch] Fetching page {page_count}...")
            
            response = requests.get(url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
            
            if response.status_code == 200:
                response_data = response.json()
                metrics = response_data.get('metrics', [])
                all_metrics.extend(metrics)
                print(f"[Metrics Fetch] Page {page_count}: Retrieved {len(metrics)} metrics (total so far: {len(all_metrics)})")
                
                # Check for next page
                next_page_token = response_data.get('next_page_token')
                if next_page_token:
                    page_token = next_page_token
                    print(f"[Metrics Fetch] More pages available, continuing...")
                else:
                    # No more pages
                    print(f"[Metrics Fetch] No more pages.")
                    break
            else:
                print(f"[Metrics Fetch] ERROR: API returned status {response.status_code}")
                print(f"[Metrics Fetch] Response: {response.text}")
                return {'success': False, 'error': f"Failed to get metrics. Status: {response.status_code}", 'response': response.text}
        
        print(f"[Metrics Fetch] COMPLETE: Retrieved {len(all_metrics)} total metrics across {page_count} page(s)")
        
        # SKIP DEDUPLICATION FOR TESTING (branch will be thrown away)
        # Deduplicate metrics by ID (in case API returns duplicates across pages)
        # seen_metric_ids = {}
        # deduplicated_metrics = []
        # duplicate_count = 0
        # for metric in all_metrics:
        #     metric_id = metric.get('id') or metric.get('metadata', {}).get('id')
        #     if metric_id:
        #         if metric_id not in seen_metric_ids:
        #             seen_metric_ids[metric_id] = True
        #             deduplicated_metrics.append(metric)
        #         else:
        #             duplicate_count += 1
        #     else:
        #         deduplicated_metrics.append(metric)
        # if duplicate_count > 0:
        #     print(f"[Metrics Fetch] WARNING: Found {duplicate_count} duplicate metric(s) - removed duplicates")
        # return {'success': True, 'metrics': deduplicated_metrics}
        
        return {'success': True, 'metrics': all_metrics}
            
    except Exception as e:
        print(f"[Metrics Fetch] EXCEPTION: {str(e)}")
        return {'success': False, 'error': f"Error getting metrics: {str(e)}"}

def delete_metric_rest(server_url, auth_token, metric_id):
    """Delete a Pulse metric."""
    url = f"{server_url}/api/-/pulse/metrics/{metric_id}"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    try:
        response = requests.delete(url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code == 204:
            return {'success': True}
        else:
            return {'success': False, 'error': f"Failed to delete metric. Status: {response.status_code}", 'response': response.text}
            
    except Exception as e:
        return {'success': False, 'error': f"Error deleting metric: {str(e)}"}

def get_all_subscriptions_rest(server_url, auth_token):
    """Get all subscriptions on the site, handling pagination."""
    headers = {
        'X-Tableau-Auth': auth_token,
        'Accept': 'application/json'
    }
    
    all_subscriptions = []
    page_token = None
    page_count = 0
    page_size = 100  # Reasonable page size for subscriptions
    
    print(f"[Subscriptions Fetch] Starting to retrieve all subscriptions...")
    print(f"[Subscriptions Fetch] Page size: {page_size}")
    
    try:
        while True:
            # Build URL with pagination
            url = f"{server_url}/api/-/pulse/subscriptions?page_size={page_size}"
            if page_token:
                url += f"&page_token={page_token}"
            
            page_count += 1
            print(f"[Subscriptions Fetch] Fetching page {page_count}...")
            
            response = requests.get(url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
            
            if response.status_code == 200:
                response_data = response.json()
                subscriptions = response_data.get('subscriptions', [])
                all_subscriptions.extend(subscriptions)
                print(f"[Subscriptions Fetch] Page {page_count}: Retrieved {len(subscriptions)} subscriptions (total so far: {len(all_subscriptions)})")
                
                # Check for next page
                next_page_token = response_data.get('next_page_token')
                if next_page_token:
                    page_token = next_page_token
                    print(f"[Subscriptions Fetch] More pages available, continuing...")
                else:
                    print(f"[Subscriptions Fetch] No more pages.")
                    break
            else:
                print(f"[Subscriptions Fetch] ERROR: API returned status {response.status_code}")
                return {'success': False, 'error': f"Failed to get subscriptions. Status: {response.status_code}"}
        
        print(f"[Subscriptions Fetch] COMPLETE: Retrieved {len(all_subscriptions)} total subscriptions across {page_count} page(s)")
        return {'success': True, 'subscriptions': all_subscriptions}
            
    except Exception as e:
        print(f"[Subscriptions Fetch] EXCEPTION: {str(e)}")
        return {'success': False, 'error': f"Error getting subscriptions: {str(e)}"}

def create_scoped_metric_rest(server_url, auth_token, definition_id, metric_specification):
    """Create a new scoped metric using getOrCreate endpoint."""
    url = f"{server_url}/api/-/pulse/metrics:getOrCreate"
    
    headers = {
        'X-Tableau-Auth': auth_token,
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    payload = {
        "definition_id": definition_id,
        "specification": metric_specification
    }
    
    try:
        response = requests.post(url, headers=headers, json=payload, verify=True, timeout=REQUEST_TIMEOUT)
        
        # Accept both 200 (OK) and 201 (Created) as success
        if response.status_code in [200, 201]:
            response_data = response.json()
            metric_data = response_data.get('metric', {})
            is_created = response_data.get('is_metric_created', False)
            
            return {
                'success': True, 
                'metric': metric_data,
                'is_newly_created': is_created
            }
        else:
            return {'success': False, 'error': f"Failed to create metric. Status: {response.status_code}", 'response': response.text}
            
    except Exception as e:
        return {'success': False, 'error': f"Error creating metric: {str(e)}"}

# ------------------------------
# User Preferences Functions (from Update_Pulse_User_Preferences.py)
# ------------------------------

def authenticate_tableau_rest(server_url, api_version, site_content_url, auth_method, username=None, password=None, pat_name=None, pat_token=None):
    """Authenticate using XML format and return auth data."""
    signin_url = f"{server_url}/api/{api_version}/auth/signin"
    
    try:
        if auth_method == "pat":
            xml_request = f"""<?xml version='1.0' encoding='UTF-8'?>
<tsRequest>
    <credentials personalAccessTokenName='{pat_name}' 
                personalAccessTokenSecret='{pat_token}'>
        <site contentUrl='{site_content_url}' />
    </credentials>
</tsRequest>"""
        else:  # username/password
            xml_request = f"""<?xml version='1.0' encoding='UTF-8'?>
<tsRequest>
    <credentials name='{username}' password='{password}'>
        <site contentUrl='{site_content_url}' />
    </credentials>
</tsRequest>"""
        
        headers = {
            'Content-Type': 'application/xml',
            'Accept': 'application/xml'
        }
        
        response = requests.post(signin_url, data=xml_request, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code == 200:
            root = ET.fromstring(response.text)
            
            # Extract authentication token
            credentials = root.find('.//{http://tableau.com/api}credentials')
            if credentials is not None:
                auth_token = credentials.get('token')
                
                # Extract site ID
                site = credentials.find('.//{http://tableau.com/api}site')
                site_id = site.get('id') if site is not None else None
                
                # Extract user ID
                user = credentials.find('.//{http://tableau.com/api}user')
                user_id = user.get('id') if user is not None else None
                
                return {
                    'success': True,
                    'auth_token': auth_token,
                    'site_id': site_id,
                    'user_id': user_id
                }
            else:
                return {'success': False, 'error': 'Could not extract authentication token from response'}
        else:
            detail = response.text[:500] if response.text else ''
            return {'success': False, 'error': f'Authentication failed with status code: {response.status_code}. Response: {detail}'}
            
    except Exception as e:
        return {'success': False, 'error': f'Authentication error: {str(e)}'}

def get_users_on_site(server_url, api_version, site_id, auth_token):
    """Get all users on the site."""
    all_users = []
    page_number = 1
    page_size = 100
    
    while True:
        users_url = f"{server_url}/api/{api_version}/sites/{site_id}/users?pageSize={page_size}&pageNumber={page_number}"
        
        try:
            headers = {
                'X-Tableau-Auth': auth_token,
                'Accept': 'application/json'
            }
            
            response = requests.get(users_url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)
            
            if response.status_code == 200:
                data = json.loads(response.text)
                
                users = data.get('users', {}).get('user', [])
                if isinstance(users, dict):
                    users = [users]
                
                users_batch = []
                for user in users:
                    user_info = {
                        'id': user.get('id', ''),
                        'name': user.get('name', ''),
                        'email': user.get('email', ''),
                        'siteRole': user.get('siteRole', ''),
                        'fullName': user.get('fullName', '')
                    }
                    users_batch.append(user_info)
                
                all_users.extend(users_batch)
                
                # Check pagination
                pagination = data.get('pagination', {})
                page_number_current = int(pagination.get('pageNumber', 1))
                page_size_current = int(pagination.get('pageSize', 100))
                total_available = int(pagination.get('totalAvailable', 0))
                
                if (page_number_current * page_size_current) >= total_available:
                    break
                
                page_number += 1
            else:
                return {'success': False, 'error': f'Failed to get users. Status: {response.status_code}'}
                
        except Exception as e:
            return {'success': False, 'error': f'Error fetching users: {str(e)}'}
    
    return {'success': True, 'users': all_users}

def find_users_by_emails(users, emails):
    """Find multiple users by their email addresses."""
    results = {}
    
    for email in emails:
        email_lower = email.lower().strip()
        found_user = None
        
        for user in users:
            if user.get('email', '').lower() == email_lower:
                found_user = user
                break
        
        results[email] = found_user
    
    return results

def build_preferences_payload(preferences, user_luid, current_user_id):
    """Transform user preferences to match the Pulse API request structure."""
    api_payload = {}
    
    # Add cadence if present
    if preferences.get('cadence'):
        api_payload['cadence'] = preferences['cadence']
    
    # Transform channel preferences
    channel_prefs_request = []
    
    if preferences.get('email_channel'):
        channel_prefs_request.append({
            'channel': 'DELIVERY_CHANNEL_EMAIL',
            'status': preferences['email_channel']
        })
    
    if preferences.get('slack_channel'):
        channel_prefs_request.append({
            'channel': 'DELIVERY_CHANNEL_SLACK',
            'status': preferences['slack_channel']
        })
    
    if channel_prefs_request:
        api_payload['channel_preferences_request'] = channel_prefs_request
    
    # Add metric grouping preferences if present
    if preferences.get('group_by') and preferences.get('sort_order'):
        api_payload['metric_grouping_preferences'] = {
            'group_by': preferences['group_by'],
            'sort_order': preferences['sort_order']
        }
    elif preferences.get('group_by'):
        api_payload['metric_grouping_preferences'] = {
            'group_by': preferences['group_by']
        }
    elif preferences.get('sort_order'):
        api_payload['metric_grouping_preferences'] = {
            'sort_order': preferences['sort_order']
        }
    
    # Add user_id for system admin capability (when updating other users)
    if user_luid and user_luid != current_user_id:
        api_payload['user_id'] = user_luid
    
    return api_payload

def update_pulse_preferences(server_url, auth_token, user_luid, preferences, current_user_id):
    """Update Pulse user preferences via REST API."""
    pulse_url = f"{server_url}/api/-/pulse/user/preferences"
    
    # Transform preferences to match the API request structure
    api_payload = build_preferences_payload(preferences, user_luid, current_user_id)
    
    if not api_payload:
        return {'success': False, 'error': 'No preferences to update'}
    
    try:
        headers = {
            'X-Tableau-Auth': auth_token,
            'Content-Type': 'application/vnd.tableau.pulse.subscriptionservice.v1.UpdateUserPreferencesRequest+json',
            'Accept': 'application/vnd.tableau.pulse.subscriptionservice.v1.UpdateUserPreferencesResponse+json'
        }
        
        response = requests.patch(pulse_url, json=api_payload, headers=headers, verify=True)
        
        if response.status_code in [200, 204]:
            return {'success': True, 'message': 'Pulse preferences updated successfully'}
        else:
            error_msg = f"Failed to update preferences. Status: {response.status_code}"
            if response.text:
                error_msg += f" Response: {response.text}"
            return {'success': False, 'error': error_msg}
            
    except Exception as e:
        return {'success': False, 'error': f'Error updating preferences: {str(e)}'}

# ------------------------------
# Tableau Hyper Extract Functions
# ------------------------------

def publish_hyper_file(server_url, site_id, auth_token, project_name, datasource_name, hyper_file_path, api_version='3.19'):
    """
    Publish a Hyper file as a datasource to Tableau Cloud/Server.
    Based on: https://github.com/tableau/hyper-api-samples/tree/main/Community-Supported/publish-multi-table-hyper
    
    Args:
        server_url: Tableau server URL
        site_id: Site ID
        auth_token: Authentication token
        project_name: Project name where datasource will be published
        datasource_name: Name for the published datasource
        hyper_file_path: Path to the .hyper file
        api_version: Tableau API version
    
    Returns:
        dict: {'success': bool, 'datasource_id': str, 'error': str}
    """
    try:
        # Step 1: Get ALL projects (including nested ones) with pagination
        all_projects = []
        page_number = 1
        page_size = 1000  # Max page size
        
        while True:
            projects_url = f"{server_url}/api/{api_version}/sites/{site_id}/projects?pageSize={page_size}&pageNumber={page_number}"
            print(f"DEBUG: Fetching projects page {page_number}: {projects_url}")
            
            projects_response = requests.get(
                projects_url,
                headers={'X-Tableau-Auth': auth_token},
                verify=True,
                timeout=30
            )
            
            if projects_response.status_code != 200:
                return {
                    'success': False,
                    'error': f'Failed to get projects: {projects_response.status_code}'
                }
            
            projects_data = ET.fromstring(projects_response.content)
            
            # Parse pagination info
            pagination = projects_data.find('.//t:pagination', {'t': 'http://tableau.com/api'})
            
            # Collect projects from this page
            page_projects = []
            for project in projects_data.findall('.//t:project', {'t': 'http://tableau.com/api'}):
                proj_name = project.get('name')
                proj_id = project.get('id')
                parent_id = project.get('parentProjectId')
                
                project_info = {
                    'name': proj_name,
                    'id': proj_id,
                    'parentProjectId': parent_id
                }
                all_projects.append(project_info)
                page_projects.append(proj_name)
            
            print(f"DEBUG: Page {page_number} returned {len(page_projects)} projects")
            
            # Check if there are more pages
            if pagination is not None:
                total_available = int(pagination.get('totalAvailable', 0))
                page_size_returned = int(pagination.get('pageSize', page_size))
                
                if page_number * page_size_returned >= total_available:
                    break
            else:
                # No pagination element means all results returned
                break
            
            page_number += 1
        
        print(f"DEBUG: Total projects fetched: {len(all_projects)}")
        print(f"DEBUG: Sample project names: {[p['name'] for p in all_projects[:5]]}")
        
        # Find the project by name (exact match first)
        project_id = None
        for project in all_projects:
            if project['name'] == project_name:
                project_id = project['id']
                print(f"DEBUG: Found exact match: '{project['name']}' -> ID: {project_id}")
                break
        
        # If no exact match, try case-insensitive and trimmed
        if not project_id:
            project_name_lower = project_name.lower().strip()
            for project in all_projects:
                if project['name'] and project['name'].lower().strip() == project_name_lower:
                    project_id = project['id']
                    print(f"DEBUG: Found case-insensitive match: '{project['name']}' -> ID: {project_id}")
                    break
        
        if not project_id:
            all_project_names = [p['name'] for p in all_projects]
            print(f"DEBUG: Available projects ({len(all_project_names)}): {all_project_names}")
            return {
                'success': False,
                'error': f'Project "{project_name}" not found. Available projects: {", ".join(all_project_names[:20])}'
            }
        
        # Step 2: Build multipart request
        publish_url = f"{server_url}/api/{api_version}/sites/{site_id}/datasources"
        
        # Create the XML payload
        xml_payload = f"""<?xml version='1.0' encoding='UTF-8'?>
<tsRequest>
    <datasource name='{datasource_name}'>
        <project id='{project_id}' />
    </datasource>
</tsRequest>"""
        
        # Read the Hyper file
        with open(hyper_file_path, 'rb') as f:
            hyper_data = f.read()
        
        # Create multipart form data
        boundary = '----WebKitFormBoundary7MA4YWxkTrZu0gW'
        
        body_parts = []
        
        # Part 1: XML payload
        body_parts.append(f'--{boundary}'.encode())
        body_parts.append(b'Content-Disposition: form-data; name="request_payload"')
        body_parts.append(b'Content-Type: text/xml')
        body_parts.append(b'')
        body_parts.append(xml_payload.encode('utf-8'))
        
        # Part 2: Hyper file
        body_parts.append(f'--{boundary}'.encode())
        body_parts.append(f'Content-Disposition: form-data; name="tableau_datasource"; filename="{os.path.basename(hyper_file_path)}"'.encode())
        body_parts.append(b'Content-Type: application/octet-stream')
        body_parts.append(b'')
        body_parts.append(hyper_data)
        
        # End boundary
        body_parts.append(f'--{boundary}--'.encode())
        
        body = b'\r\n'.join(body_parts)
        
        # Step 3: Publish the datasource
        headers = {
            'X-Tableau-Auth': auth_token,
            'Content-Type': f'multipart/mixed; boundary={boundary}'
        }
        
        publish_response = requests.post(
            publish_url,
            data=body,
            headers=headers,
            verify=True,
            timeout=120
        )
        
        if publish_response.status_code in [200, 201]:
            response_data = ET.fromstring(publish_response.content)
            datasource = response_data.find('.//t:datasource', {'t': 'http://tableau.com/api'})
            
            if datasource is not None:
                datasource_id = datasource.get('id')
                datasource_web_url = datasource.find('.//t:webpageUrl', {'t': 'http://tableau.com/api'})
                web_url = datasource_web_url.text if datasource_web_url is not None else None
                
                return {
                    'success': True,
                    'datasource_id': datasource_id,
                    'web_url': web_url
                }
        
        return {
            'success': False,
            'error': f'Publish failed: {publish_response.status_code} - {publish_response.text}'
        }
        
    except Exception as e:
        return {
            'success': False,
            'error': f'Failed to publish datasource: {str(e)}',
            'traceback': traceback.format_exc()
        }

def create_multi_table_hyper_extract(tables_data, output_path):
    """
    Create a Tableau Hyper extract with multiple unrelated tables.
    
    Args:
        tables_data: List of dicts with keys:
                    - 'table_name': Name of the table
                    - 'columns': List of tuples (column_name, SqlType, dict_key)
                    - 'data': List of dictionaries with data
        output_path: Path to save .hyper file
    
    Returns:
        dict: {'success': bool, 'file_path': str, 'table_counts': dict, 'error': str}
    """
    if not HYPER_AVAILABLE:
        return {
            'success': False,
            'error': 'tableauhyperapi not installed. Run: pip install tableauhyperapi'
        }
    
    try:
        print(f"DEBUG: Creating multi-table Hyper extract with {len(tables_data)} tables")
        
        table_counts = {}
        
        # Start a new private local Hyper instance
        with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU, 'pulse-api-utilities') as hyper:
            
            # Create the .hyper file, replace it if it already exists
            with Connection(endpoint=hyper.endpoint,
                          create_mode=CreateMode.CREATE_AND_REPLACE,
                          database=output_path) as connection:
                
                # Create the schema
                connection.catalog.create_schema('Extract')
                
                # Process each table
                for table_info in tables_data:
                    table_name = table_info['table_name']
                    column_definitions = table_info['columns']
                    data_rows = table_info['data']
                    
                    print(f"DEBUG: Creating table '{table_name}' with {len(data_rows)} rows")
                    
                    # Create the table definition
                    columns = [TableDefinition.Column(col_name, sql_type) for col_name, sql_type, _ in column_definitions]
                    schema = TableDefinition(
                        table_name=TableName('Extract', table_name),
                        columns=columns
                    )
                    
                    # Create the table in the connection catalog
                    connection.catalog.create_table(schema)
                    
                    # Insert data using Inserter for better performance
                    with Inserter(connection, schema) as inserter:
                        for row in data_rows:
                            row_values = [row.get(dict_key) for _, _, dict_key in column_definitions]
                            inserter.add_row(row_values)
                        inserter.execute()
                    
                    # Count rows
                    row_count = connection.execute_scalar_query(f"SELECT COUNT(*) FROM {schema.table_name}")
                    table_counts[table_name] = row_count
                    print(f"DEBUG: Table '{table_name}' has {row_count} rows")
        
        print(f"DEBUG: Multi-table Hyper extract created successfully")
        return {
            'success': True,
            'file_path': output_path,
            'table_counts': table_counts
        }
        
    except Exception as e:
        print(f"ERROR creating multi-table Hyper extract: {str(e)}")
        print(traceback.format_exc())
        return {
            'success': False,
            'error': f'Failed to create multi-table Hyper extract: {str(e)}',
            'traceback': traceback.format_exc()
        }

def create_hyper_extract_from_data(data_rows, column_definitions, output_path, table_name='Extract'):
    """
    Create a Tableau Hyper extract from data rows.
    
    Args:
        data_rows: List of dictionaries with data
        column_definitions: List of tuples (column_name, 'text', dict_key).
                           Only the logical 'text' descriptor is supported;
                           dict_key is the actual key in the data dictionary.
        output_path: Path to save .hyper file
        table_name: Name of the table in the extract
    
    Returns:
        dict: {'success': bool, 'file_path': str, 'error': str}
    """
    if not HYPER_AVAILABLE:
        return {
            'success': False,
            'error': 'tableauhyperapi not installed. Run: pip install tableauhyperapi'
        }
    
    try:
        native_columns = []
        for column_name, descriptor, dict_key in column_definitions:
            if descriptor != 'text':
                raise ValueError(f'Unsupported Hyper type descriptor: {descriptor}')
            native_columns.append((column_name, SqlType.text(), dict_key))

        print(f"DEBUG: Creating Hyper extract with {len(data_rows)} rows")
        if data_rows:
            print(f"DEBUG: First row keys: {list(data_rows[0].keys())}")
            print(f"DEBUG: First row data: {data_rows[0]}")
        
        # Step 1: Start a new private local Hyper instance
        with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU, 'pulse-api-utilities') as hyper:
            
            # Step 2: Create the .hyper file, replace it if it already exists
            with Connection(endpoint=hyper.endpoint,
                          create_mode=CreateMode.CREATE_AND_REPLACE,
                          database=output_path) as connection:
                
                # Step 3: Create the schema
                connection.catalog.create_schema('Extract')
                
                # Step 4: Create the table definition
                columns = [TableDefinition.Column(col_name, sql_type) for col_name, sql_type, _ in native_columns]
                schema = TableDefinition(
                    table_name=TableName('Extract', table_name),
                    columns=columns
                )
                
                # Step 5: Create the table in the connection catalog
                connection.catalog.create_table(schema)
                
                # Step 6: Insert data using Inserter for better performance
                with Inserter(connection, schema) as inserter:
                    for row in data_rows:
                        # Use the dict_key (third element) to get the actual value from the row
                        row_values = [row.get(dict_key) for _, _, dict_key in column_definitions]
                        print(f"DEBUG: Inserting row values: {row_values}")
                        inserter.add_row(row_values)
                    inserter.execute()
                
                row_count = connection.execute_scalar_query(f"SELECT COUNT(*) FROM {schema.table_name}")
                print(f"DEBUG: Final row count in Hyper: {row_count}")
                
        return {
            'success': True,
            'file_path': output_path,
            'row_count': row_count
        }
        
    except Exception as e:
        print(f"ERROR creating Hyper extract: {str(e)}")
        print(traceback.format_exc())
        return {
            'success': False,
            'error': f'Failed to create Hyper extract: {str(e)}',
            'traceback': traceback.format_exc()
        }

# ------------------------------
# Tableau Cloud Manager (TCM) Functions
# ------------------------------

def tcm_login(tcm_uri, pat_token):
    """Login to Tableau Cloud Manager and get session token."""
    url = f"{tcm_uri}/api/v1/pat/login"
    
    headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    payload = {
        'token': pat_token
    }
    
    try:
        print(f"DEBUG: Attempting TCM login to: {url}")
        print(f"DEBUG: Payload: {json.dumps({'token': '***REDACTED***'})}")
        
        response = requests.post(url, headers=headers, json=payload, verify=True, timeout=REQUEST_TIMEOUT)
        
        print(f"DEBUG: TCM login response status: {response.status_code}")
        print(f"DEBUG: TCM login response headers: {dict(response.headers)}")
        
        try:
            response_json = response.json()
            redacted = {k: ('***REDACTED***' if k == 'sessionToken' else v) for k, v in response_json.items()}
            print(f"DEBUG: TCM login response body: {json.dumps(redacted, indent=2)}")
        except:
            print(f"DEBUG: TCM login response body (not JSON): [redacted]")
        
        if response.status_code == 200:
            response_data = response.json()
            session_token = response_data.get('sessionToken')
            tenant_id = response_data.get('tenantId')
            
            if session_token and tenant_id:
                print(f"DEBUG: Successfully got session token and tenant_id: {tenant_id}")
                return {
                    'success': True,
                    'session_token': session_token,
                    'tenant_id': tenant_id
                }
            else:
                return {'success': False, 'error': 'Missing sessionToken or tenantId in response', 'response': response.text}
        else:
            return {
                'success': False,
                'error': f"Login failed. Status: {response.status_code}",
                'response': response.text
            }
    except Exception as e:
        tb = traceback.format_exc()
        print(f"DEBUG: Exception during TCM login: {tb}")
        return {'success': False, 'error': f"Error during TCM login: {str(e)}", 'traceback': tb}

def tcm_get_activity_log_paths(tcm_uri, session_token, tenant_id, site_id, start_time, end_time, event_type=None, max_pages=50):
    """Get list of activity log file paths - Step 1: GET request with pagination support."""
    all_file_paths = []
    page_token = None
    page_count = 0
    response_data = None
    warnings = []
    hit_limit = False
    
    headers = {
        'x-tableau-session-token': session_token,
        'Accept': 'application/json'
    }
    
    try:
        while True:
            page_count += 1
            
            # Safety limit to prevent timeouts
            if page_count > max_pages:
                warnings.append(f'Stopped at page limit ({max_pages})')
                hit_limit = True
                break
            
            # Build URL with pagination token if available - URL encode the datetime strings
            encoded_start = quote(start_time, safe='')
            encoded_end = quote(end_time, safe='')
            url = f"{tcm_uri}/api/v1/tenants/{tenant_id}/sites/{site_id}/activitylog?startTime={encoded_start}&endTime={encoded_end}"
            
            # Add eventType to API call if specified (server-side filtering)
            if event_type:
                url += f"&eventType={quote(event_type, safe='')}"
            
            if page_token:
                # URL-encode the pagination token so '+' and '&' remain part of its value.
                url += f"&pageToken={quote(page_token, safe='')}"
            
            print(f"DEBUG: Getting activity log paths (page {page_count})")
            print(f"DEBUG: URL: {url}")
            print(f"DEBUG: Filtering for event_type: {event_type if event_type else 'None (all events)'}")
            
            # Add timeout to prevent hanging
            response = requests.get(url, headers=headers, verify=True, timeout=30)
            
            print(f"DEBUG: Get paths response status (page {page_count}): {response.status_code}")
            
            if response.status_code != 200:
                warnings.append(f'Failed to get file paths on page {page_count}. Status: {response.status_code}')
                break

            if not response.text.strip():
                warnings.append(f'Empty response on page {page_count}')
                break
            
            response_data = response.json()
            
            if not isinstance(response_data, dict):
                warnings.append(f'Invalid response object on page {page_count}')
                break

            file_paths = response_data.get('files')
            if not isinstance(file_paths, list):
                warnings.append(f'Missing or invalid file path collection on page {page_count}')
                break
            
            print(f"DEBUG: Raw file paths on page {page_count}: {len(file_paths)}")
            
            for fp in file_paths:
                path = fp.get('path') if isinstance(fp, dict) else None
                if not isinstance(path, str) or not path.strip():
                    warnings.append(f'Invalid file path entry on page {page_count}')
                    continue
                if event_type and f'/eventType={event_type}/' not in path:
                    warnings.append(f'Unexpected file path for event type {event_type} on page {page_count}')
                    continue
                if path not in all_file_paths:
                    all_file_paths.append(path)
            
            # Check for pagination token
            page_token = response_data.get('pageToken')
            # Match the first-party Platform Data Loader: missing/null/empty ends pagination.
            if page_token is not None and (not isinstance(page_token, str)
                                           or (page_token != '' and not page_token.strip())):
                warnings.append(f'Invalid page token on page {page_count}')
                break
            if not page_token:
                print(f"DEBUG: No more pages, total file paths: {len(all_file_paths)}")
                break
            
            print(f"DEBUG: More pages available, continuing...")
        
    except requests.exceptions.Timeout:
        warnings.append(f'Request timed out on page {page_count}')
    except Exception as e:
        warnings.append(f'Error getting activity log paths on page {page_count}: {str(e)}')

    return {
        'success': not warnings or bool(all_file_paths),
        'complete': not warnings,
        'warnings': warnings,
        'error': '; '.join(warnings),
        'file_paths': all_file_paths,
        'raw_response': response_data,
        'page_count': page_count,
        'partial': bool(warnings),
        'hit_limit': hit_limit
    }

def tcm_get_download_urls(tcm_uri, session_token, tenant_id, site_id, file_paths):
    """Get download URLs for activity log files - Step 2: POST request."""
    url = f"{tcm_uri}/api/v1/tenants/{tenant_id}/sites/{site_id}/activitylog"
    
    headers = {
        'x-tableau-session-token': session_token,
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    # If file_paths contains dicts with a 'path' or 'file' key, extract them
    processed_paths = []
    for fp in file_paths:
        if isinstance(fp, dict):
            # It's a dict, try to get the actual path
            processed_paths.append(fp.get('path') or fp.get('file') or fp.get('filePath'))
        else:
            # It's already a string
            processed_paths.append(fp)
    
    print(f"DEBUG: Original file_paths count: {len(file_paths)}")
    print(f"DEBUG: Processed file_paths count: {len(processed_paths)}")
    if processed_paths:
        print(f"DEBUG: First processed path: {processed_paths[0]}")
    
    payload = {
        'tenantId': tenant_id,
        'files': processed_paths
    }
    
    try:
        print(f"DEBUG: Posting to get download URLs: {url}")
        print(f"DEBUG: Sending {len(file_paths)} original file paths")
        print(f"DEBUG: Processed {len(processed_paths)} file paths for POST")
        
        response = requests.post(url, headers=headers, json=payload, verify=True, timeout=60)
        
        print(f"DEBUG: Get URLs response status: {response.status_code}")
        
        if response.status_code in [200, 201, 202]:
            response_data = response.json()
            # Response should contain 'url' key with download URLs
            return {
                'success': True,
                'data': response_data
            }
        else:
            return {
                'success': False,
                'error': f"Failed to get download URLs. Status: {response.status_code}",
                'response': response.text
            }
    except Exception as e:
        tb = traceback.format_exc()
        print(f"DEBUG: Exception getting download URLs: {tb}")
        return {'success': False, 'error': f"Error getting download URLs: {str(e)}"}

def tcm_download_log_file(download_url, session_token=None):
    """Download a single activity log file - Step 3: Download from S3 pre-signed URL."""
    # S3 pre-signed URLs don't need authentication headers
    try:
        print(f"DEBUG: Downloading from URL (first 100 chars): {download_url[:100]}...")
        response = requests.get(download_url, verify=True, stream=True, timeout=REQUEST_TIMEOUT)
        
        if response.status_code == 200:
            # Return the content as text
            return {'success': True, 'content': response.text}
        else:
            return {
                'success': False,
                'error': f"Download failed. Status: {response.status_code}",
                'response': response.text
            }
    except Exception as e:
        return {'success': False, 'error': f"Error downloading log file: {str(e)}"}

# ------------------------------
# Flask Routes
# ------------------------------

@app.route('/')
def index():
    """Main page with Pulse Definition Copier UI"""
    response = render_template('index.html')
    from flask import make_response
    resp = make_response(response)
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate'
    resp.headers['Pragma'] = 'no-cache'
    return resp

@app.route('/api/hello')
def api_hello():
    """API endpoint that returns JSON hello message"""
    return {'message': 'Hello World from API!', 'status': 'success'}

@app.route('/copy-definitions', methods=['POST'])
def copy_definitions():
    """Handle the form submission and copy pulse definitions"""
    import queue as _queue
    import threading

    data = request.get_json()

    source_host = data.get('source_host', '').strip()
    source_content_url = data.get('source_content_url', '').strip()
    source_auth_method = data.get('source_auth_method')
    source_datasource = data.get('source_datasource', '').strip()
    dest_host = data.get('dest_host', '').strip()
    dest_content_url = data.get('dest_content_url', '').strip()
    dest_auth_method = data.get('dest_auth_method')
    dest_datasource = data.get('dest_datasource', '').strip()
    definition_ids = data.get('definition_ids', '').strip() or 'all'
    follow_self = data.get('follow_self', False)

    _DONE = object()

    def worker(q):
        """Run all blocking API calls in a background thread, putting messages on the queue."""
        token_a = token_b = None
        def put(msg):
            q.put(msg)
        def progress(msg, success=True):
            put({'type': 'progress', 'success': success, 'message': msg})
        def error(msg):
            put({'type': 'error', 'success': False, 'error': msg})

        try:
            required_fields = [source_host, source_content_url, source_datasource,
                                dest_host, dest_content_url, dest_datasource]
            if not all(required_fields):
                error('All host, content URL, and datasource fields are required')
                return

            progress('🔐 Signing in to source site...')
            try:
                if source_auth_method == 'u':
                    source_username = data.get('source_username', '').strip()
                    source_password = data.get('source_password', '').strip()
                    if not source_username or not source_password:
                        error('Source username and password are required')
                        return
                    token_a, site_id_a, _ = sign_in_rest(source_host, source_content_url, source_username, source_password)
                elif source_auth_method == 'p':
                    source_pat_name = data.get('source_pat_name', '').strip()
                    source_pat_secret = data.get('source_pat_secret', '').strip()
                    if not source_pat_name or not source_pat_secret:
                        error('Source PAT name and secret are required')
                        return
                    token_a, site_id_a, _ = sign_in_rest(source_host, source_content_url,
                                                         pat_name=source_pat_name, pat_secret=source_pat_secret)
                else:
                    error('Invalid source authentication method')
                    return
            except Exception as e:
                error(f'Source authentication failed: {str(e)}')
                return
            progress('✅ Signed in to source site')

            progress('🔐 Signing in to destination site...')
            try:
                if dest_auth_method == 'u':
                    dest_username = data.get('dest_username', '').strip()
                    dest_password = data.get('dest_password', '').strip()
                    if not dest_username or not dest_password:
                        error('Destination username and password are required')
                        return
                    token_b, site_id_b, dest_user_id = sign_in_rest(dest_host, dest_content_url, dest_username, dest_password)
                elif dest_auth_method == 'p':
                    dest_pat_name = data.get('dest_pat_name', '').strip()
                    dest_pat_secret = data.get('dest_pat_secret', '').strip()
                    if not dest_pat_name or not dest_pat_secret:
                        error('Destination PAT name and secret are required')
                        return
                    token_b, site_id_b, dest_user_id = sign_in_rest(dest_host, dest_content_url,
                                                                     pat_name=dest_pat_name, pat_secret=dest_pat_secret)
                else:
                    error('Invalid destination authentication method')
                    return
            except Exception as e:
                error(f'Destination authentication failed: {str(e)}')
                return
            progress('✅ Signed in to destination site')

            progress(f'🔍 Looking up source datasource: {source_datasource}...')
            try:
                datasource_id_a = get_datasource_id_rest(source_host, token_a, site_id_a, source_datasource)
                progress(f'✅ Found source datasource: {source_datasource}')
            except Exception as e:
                error(f'Source datasource lookup failed: {str(e)}')
                return

            progress(f'🔍 Looking up destination datasource: {dest_datasource}...')
            try:
                datasource_id_b = get_datasource_id_rest(dest_host, token_b, site_id_b, dest_datasource)
                progress(f'✅ Found destination datasource: {dest_datasource}')
            except Exception as e:
                error(f'Destination datasource lookup failed: {str(e)}')
                return

            try:
                definition_ids_to_copy = get_definitions_to_copy(source_host, token_a, datasource_id_a, definition_ids)
                if not definition_ids_to_copy:
                    error('No definitions found to copy')
                    return
                progress(f'✅ Found {len(definition_ids_to_copy)} definition(s) to copy')
            except Exception as e:
                error(f'Definition lookup failed: {str(e)}')
                return

            copied_count = 0
            failed_count = 0
            results = []

            for def_id in definition_ids_to_copy:
                try:
                    definition_a = get_pulse_definition(source_host, def_id, token_a)
                    def_name = definition_a['metadata']['name']
                    payload = build_definition_payload(definition_a, datasource_id_b)
                    new_definition = create_pulse_definition(dest_host, token_b, payload)

                    if new_definition and "definition" in new_definition and "metadata" in new_definition["definition"]:
                        copied_count += 1
                        results.append({'success': True, 'message': f'✅ Created: {def_name}'})
                        progress(f'✅ Created: {def_name}')

                        if follow_self:
                            try:
                                new_def_id = new_definition["definition"]["metadata"]["id"]
                                metrics = get_metrics_for_definition_swap(dest_host, new_def_id, token_b)
                                default_metric = next((m for m in metrics if m.get("is_default")), None)
                                if not default_metric and metrics:
                                    default_metric = metrics[0]
                                default_metric_id = (default_metric or {}).get("id") or (default_metric or {}).get("metadata", {}).get("id")
                                if default_metric_id:
                                    add_follower_for_swap(dest_host, default_metric_id, dest_user_id, token_b)
                                    results.append({'success': True, 'message': f'  ↳ 👤 You are now following: {def_name}'})
                                    progress(f'  ↳ 👤 You are now following: {def_name}')
                                else:
                                    results.append({'success': False, 'message': f'  ↳ ⚠️ Could not find default metric for: {def_name}'})
                                    progress(f'  ↳ ⚠️ Could not find default metric for: {def_name}', success=False)
                            except Exception as e:
                                results.append({'success': False, 'message': f'  ↳ ⚠️ Follow failed for {def_name}: {str(e)}'})
                                progress(f'  ↳ ⚠️ Follow failed for {def_name}: {str(e)}', success=False)
                    else:
                        failed_count += 1
                        results.append({'success': False, 'message': f'❌ Failed to create: {def_name}'})
                        progress(f'❌ Failed to create: {def_name}', success=False)

                except Exception as e:
                    failed_count += 1
                    results.append({'success': False, 'message': f'❌ Error copying definition {def_id}: {str(e)}'})
                    progress(f'❌ Error copying definition {def_id}: {str(e)}', success=False)

            summary = f"Completed! {copied_count} definition(s) copied successfully"
            if failed_count > 0:
                summary += f", {failed_count} failed"

            put({
                'type': 'complete',
                'success': True,
                'results': results,
                'summary': summary,
                'copied_count': copied_count,
                'failed_count': failed_count
            })

        except Exception as e:
            tb_str = traceback.format_exc()
            print(f"ERROR in copy_definitions: {tb_str}")
            error(f'Unexpected error: {str(e)}')
        finally:
            if token_a:
                force_sign_out(source_host, token_a)
            if token_b:
                force_sign_out(dest_host, token_b)
            q.put(_DONE)

    def generate():
        q = _queue.Queue()
        t = threading.Thread(target=worker, args=(q,), daemon=True)
        t.start()
        while True:
            try:
                msg = q.get(timeout=5)
                if msg is _DONE:
                    break
                yield _ndjson_line(msg)
            except _queue.Empty:
                yield _ndjson_line({'type': 'heartbeat'})

    return Response(stream_with_context(generate()), mimetype='application/x-ndjson')

@app.route('/manage-followers', methods=['POST'])
def manage_followers():
    """Handle bulk manage followers form submission"""
    try:
        results = []
        
        # Check if this is a CSV file upload
        if 'csv_file' in request.files:
            # CSV Upload Mode
            csv_file = request.files['csv_file']
            
            if csv_file.filename == '':
                return jsonify({'success': False, 'error': 'No CSV file selected'}), 400
            
            # Extract form data from multipart
            server_host = request.form.get('server_host', '').strip().rstrip('/')
            site_content_url = request.form.get('site_content_url', '').strip()
            auth_method = request.form.get('auth_method')
            action = request.form.get('action')  # 'add' or 'remove'
            metric_ids = request.form.get('metric_ids', '').strip()
            
            # Authentication data
            username = request.form.get('username', '').strip()
            password = request.form.get('password', '').strip()
            pat_name = request.form.get('pat_name', '').strip()
            pat_token = request.form.get('pat_token', '').strip()
            
            # Validate required fields
            if not all([server_host, site_content_url, auth_method, action, metric_ids]):
                return jsonify({
                    'success': False,
                    'error': 'All fields are required (server host, site content URL, auth method, action, and metric IDs)'
                }), 400
            
            if action not in ['add', 'remove']:
                return jsonify({
                    'success': False,
                    'error': 'Invalid action. Must be "add" or "remove"'
                }), 400
            
            # Parse CSV - single column with email addresses
            csv_content = csv_file.read().decode('utf-8')
            csv_reader = csv.reader(io.StringIO(csv_content))
            rows = list(csv_reader)
            
            if not rows:
                return jsonify({'success': False, 'error': 'CSV file is empty'}), 400
            
            # Check if first row looks like a header (skip it)
            first_row = rows[0]
            if len(first_row) > 0 and any(keyword in first_row[0].lower() for keyword in ['email', 'user', 'address', 'mail']):
                rows = rows[1:]  # Skip header
            
            # Extract email addresses from first column
            user_emails = []
            for row_num, row in enumerate(rows, start=1):
                if len(row) > 0:
                    email = row[0].strip()
                    if email:  # Only add non-empty emails
                        user_emails.append(email)
            
            if not user_emails:
                return jsonify({'success': False, 'error': 'No email addresses found in CSV file'}), 400
            
            results.append({'success': True, 'message': f'📄 Parsed {len(user_emails)} email addresses from CSV'})
            
        else:
            # Manual Entry Mode (JSON)
            data = request.get_json()
            
            # Extract form data
            server_host = data.get('server_host', '').strip().rstrip('/')
            site_content_url = data.get('site_content_url', '').strip()
            auth_method = data.get('auth_method')
            action = data.get('action')  # 'add' or 'remove'
            metric_ids = data.get('metric_ids', '').strip()
            user_emails_raw = data.get('user_emails', '').strip()
            
            # Authentication data
            username = data.get('username', '').strip()
            password = data.get('password', '').strip()
            pat_name = data.get('pat_name', '').strip()
            pat_token = data.get('pat_token', '').strip()
            
            # Validate required fields
            if not all([server_host, site_content_url, auth_method, action, metric_ids, user_emails_raw]):
                return jsonify({
                    'success': False,
                    'error': 'All fields are required'
                }), 400
            
            if action not in ['add', 'remove']:
                return jsonify({
                    'success': False,
                    'error': 'Invalid action. Must be "add" or "remove"'
                }), 400
            
            # Parse user emails from textarea
            user_emails = [u.strip() for u in user_emails_raw.replace('\n', ',').split(',') if u.strip()]
        
        # Parse metric IDs
        metrics = [m.strip() for m in metric_ids.split(",") if m.strip()]
        
        # Sign in to server
        try:
            if auth_method == 'password':
                if not username or not password:
                    return jsonify({'success': False, 'error': 'Username and password are required'}), 400
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "password", 
                                                     username=username, password=password)
            elif auth_method == 'pat':
                if not pat_name or not pat_token:
                    return jsonify({'success': False, 'error': 'PAT name and token are required'}), 400
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "pat", 
                                                     pat_name=pat_name, pat_token=pat_token)
            else:
                return jsonify({'success': False, 'error': 'Invalid authentication method'}), 400
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'}), 400
        
        results.append({'success': True, 'message': '✅ Signed in successfully'})
        
        # Convert emails to user IDs
        user_ids = []
        for email in user_emails:
            try:
                uid = get_user_id_by_email(server_host, rest_token, site_id, email)
                results.append({'success': True, 'message': f'✅ Found user: {email} → {uid}'})
                user_ids.append(uid)
            except Exception as e:
                results.append({'success': False, 'message': f'❌ User not found: {email} - {str(e)}'})
        
        if not user_ids:
            return jsonify({'success': False, 'error': 'No valid users found'})
        
        # Helper function to process a single metric
        def process_metric(metric_id):
            try:
                existing_followers = get_metric_followers(server_host, rest_token, metric_id)

                if action == 'add':
                    to_add = [uid for uid in user_ids if uid not in existing_followers]
                    if to_add:
                        result = batch_create_subscriptions(server_host, rest_token, metric_id, to_add)
                        return (True, result)
                    else:
                        return (True, {'success': True, 'message': f'ℹ️ All users already follow metric {metric_id}'})

                else:  # remove
                    user_ids_to_remove = [uid for uid in user_ids if uid in existing_followers]
                    if user_ids_to_remove:
                        result = remove_followers(server_host, rest_token, metric_id, user_ids_to_remove)
                        return (True, result)
                    else:
                        return (True, {'success': True, 'message': f'ℹ️ None of the users follow metric {metric_id}'})

            except Exception as e:
                return (False, {'success': False, 'message': f'❌ Failed to process metric {metric_id}: {str(e)}'})

        # Process metrics in parallel for better performance
        successful_operations = 0
        failed_operations = 0

        with ThreadPoolExecutor(max_workers=5) as executor:
            future_to_metric = {executor.submit(process_metric, metric_id): metric_id for metric_id in metrics}

            for future in as_completed(future_to_metric):
                success, result = future.result()
                results.append(result)
                if success:
                    successful_operations += 1
                else:
                    failed_operations += 1
        
        # Sign out
        force_sign_out(server_host, rest_token)
        
        # Prepare response
        action_word = "added to" if action == "add" else "removed from"
        summary = f"Completed! Users {action_word} {successful_operations} metrics successfully"
        if failed_operations > 0:
            summary += f", {failed_operations} failed"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'successful_operations': successful_operations,
            'failed_operations': failed_operations
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}'
        })

@app.route('/swap-datasources', methods=['POST'])
def swap_datasources():
    """Handle swap datasources form submission"""
    try:
        data = request.get_json()
        results = []
        
        # Extract form data
        server_host = data.get('server_host', '').strip()
        site_content_url = data.get('site_content_url', '').strip()
        auth_method = data.get('auth_method')
        definition_id = data.get('definition_id', '').strip()
        new_datasource_id = data.get('new_datasource_id', '').strip()
        remove_old_followers = data.get('remove_old_followers') == 'true'
        
        # Validate required fields
        if not all([server_host, site_content_url, auth_method, definition_id, new_datasource_id]):
            return jsonify({
                'success': False,
                'error': 'All fields are required'
            })
        
        # Sign in to server using JSON auth (consistent with original swap script)
        try:
            if auth_method == 'password':
                username = data.get('username', '').strip()
                password = data.get('password', '').strip()
                if not username or not password:
                    return jsonify({'success': False, 'error': 'Username and password are required'})
                token, site_id, _ = sign_in_rest(server_host, site_content_url, username=username, password=password)
            elif auth_method == 'pat':
                pat_name = data.get('pat_name', '').strip()
                pat_secret = data.get('pat_secret', '').strip()
                if not pat_name or not pat_secret:
                    return jsonify({'success': False, 'error': 'PAT name and secret are required'})
                token, site_id, _ = sign_in_rest(server_host, site_content_url,
                                             pat_name=pat_name, pat_secret=pat_secret)
            else:
                return jsonify({'success': False, 'error': 'Invalid authentication method'})
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'})
        
        results.append({'success': True, 'message': '✅ Signed in successfully'})
        
        # Copy Definition
        try:
            old_def = get_pulse_definition_for_swap(server_host, definition_id, token)
            payload = build_definition_payload_for_swap(old_def, new_datasource_id)
            new_def = create_pulse_definition_for_swap(server_host, token, payload)
            
            new_def_id = new_def["metadata"]["id"]
            new_def_name = new_def.get("metadata", {}).get("name")
            
            results.append({'success': True, 'message': f'✅ Created new definition: {new_def_name} (ID: {new_def_id})'})
        except Exception as e:
            force_sign_out(server_host, token)
            return jsonify({'success': False, 'error': f'Failed to copy definition: {str(e)}'})
        
        # Copy Metrics + Followers
        try:
            old_metrics = get_metrics_for_definition_swap(server_host, definition_id, token)
            results.append({'success': True, 'message': f'➡ Found {len(old_metrics)} metrics to copy'})
            
            copied_metrics = 0
            copied_followers = 0
            
            for m in old_metrics:
                # Skip the default metric
                old_metric_id = m.get("id") or m.get("metadata", {}).get("id")
                if m.get("is_default", False):
                    results.append({'success': True, 'message': f'➡ Skipping default metric: {m.get("metadata", {}).get("name", "<unknown>")}'})
                    continue

                metric_payload = {
                    "definition_id": new_def_id,
                    "specification": m.get("specification", {})
                }

                try:
                    new_metric = create_metric_for_swap(server_host, new_def_id, metric_payload, token)
                    new_metric_id = new_metric.get("metric", {}).get("id")
                    metric_name = m.get("metadata", {}).get("name", "<unknown>")
                    results.append({'success': True, 'message': f'✅ Created metric: {metric_name}'})
                    copied_metrics += 1

                    # Copy followers (subscriptions)
                    if old_metric_id and new_metric_id:
                        subscriptions = get_subscriptions_for_swap(server_host, old_metric_id, token)
                        
                        if subscriptions:
                            for sub in subscriptions:
                                user_id = sub["follower"]["user_id"]
                                try:
                                    add_follower_for_swap(server_host, new_metric_id, user_id, token)
                                    copied_followers += 1
                                except Exception as e:
                                    results.append({'success': False, 'message': f'⚠️ Failed to copy follower {user_id}: {str(e)}'})
                            
                            results.append({'success': True, 'message': f'✅ Copied {len(subscriptions)} followers to metric {metric_name}'})
                        else:
                            results.append({'success': True, 'message': f'ℹ️ No followers found for metric {metric_name}'})

                except Exception as e:
                    results.append({'success': False, 'message': f'❌ Failed to create metric {metric_name}: {str(e)}'})

        except Exception as e:
            force_sign_out(server_host, token)
            return jsonify({'success': False, 'error': f'Failed to copy metrics: {str(e)}'})
        
        # Optionally remove old followers
        if remove_old_followers:
            try:
                results.append({'success': True, 'message': '🧹 Removing followers from old metrics...'})
                
                for m in old_metrics:
                    metric_id = m.get("id")
                    metric_name = m.get("metadata", {}).get("name", "<unknown>")

                    if not metric_id:
                        continue

                    try:
                        subscriptions = get_subscriptions_for_swap(server_host, metric_id, token)
                        for s in subscriptions:
                            sub_id = s["id"]
                            remove_subscription_for_swap(server_host, sub_id, token)
                        results.append({'success': True, 'message': f'✅ Removed followers from metric {metric_name}'})
                    except Exception as e:
                        results.append({'success': False, 'message': f'⚠️ Failed to remove followers from metric {metric_name}: {str(e)}'})
                        
            except Exception as e:
                results.append({'success': False, 'message': f'⚠️ Error during cleanup: {str(e)}'})
        
        # Sign out
        force_sign_out(server_host, token)
        
        # Prepare response
        summary = f"Completed! Created new definition with {copied_metrics} metrics and {copied_followers} followers"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'copied_metrics': copied_metrics,
            'copied_followers': copied_followers,
            'new_definition_id': new_def_id
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}'
        })

@app.route('/update-preferences', methods=['POST'])
def update_preferences():
    """Update Tableau Pulse user preferences for single or multiple users"""
    try:
        data = request.json
        
        # Extract form data
        server_url = data.get('server_url', '').rstrip('/')
        api_version = data.get('api_version', '3.26')
        site_content_url = data.get('site_content_url', '')
        auth_method = data.get('auth_method')
        user_emails_input = data.get('user_emails', '')
        
        # Authentication data
        username = data.get('username')
        password = data.get('password')
        pat_name = data.get('pat_name')
        pat_token = data.get('pat_token')
        
        # Preferences data
        preferences = {}
        if data.get('cadence'):
            preferences['cadence'] = data.get('cadence')
        if data.get('email_channel'):
            preferences['email_channel'] = data.get('email_channel')
        if data.get('slack_channel'):
            preferences['slack_channel'] = data.get('slack_channel')
        if data.get('group_by'):
            preferences['group_by'] = data.get('group_by')
        if data.get('sort_order'):
            preferences['sort_order'] = data.get('sort_order')
        
        # Validate required fields
        if not all([server_url, auth_method, user_emails_input]):
            return jsonify({
                'success': False,
                'error': 'Missing required fields: server_url, auth_method, and user_emails are required'
            })
        
        # Validate authentication fields
        if auth_method == 'pat':
            if not all([pat_name, pat_token]):
                return jsonify({
                    'success': False,
                    'error': 'PAT authentication requires both pat_name and pat_token'
                })
        else:
            if not all([username, password]):
                return jsonify({
                    'success': False,
                    'error': 'Password authentication requires both username and password'
                })
        
        # Check if any preferences are configured
        if not preferences:
            return jsonify({
                'success': False,
                'error': 'No preferences configured. Please select at least one preference to update.'
            })
        
        # Parse user emails
        emails = []
        for email in user_emails_input.replace('\n', ',').split(','):
            email = email.strip()
            if email:
                emails.append(email)
        
        if not emails:
            return jsonify({
                'success': False,
                'error': 'No valid email addresses provided'
            })
        
        results = []
        results.append({'success': True, 'message': f'🚀 Starting preferences update for {len(emails)} user(s)...'})
        
        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Server...'})
        
        auth_result = authenticate_tableau_rest(
            server_url, api_version, site_content_url, auth_method,
            username, password, pat_name, pat_token
        )
        
        if not auth_result['success']:
            return jsonify({
                'success': False,
                'error': f"Authentication failed: {auth_result['error']}"
            })
        
        auth_token = auth_result['auth_token']
        site_id = auth_result['site_id']
        current_user_id = auth_result['user_id']
        
        results.append({'success': True, 'message': '✅ Authentication successful!'})
        
        # Get all users on site
        results.append({'success': True, 'message': '👥 Fetching users from site...'})
        
        users_result = get_users_on_site(server_url, api_version, site_id, auth_token)
        
        if not users_result['success']:
            return jsonify({
                'success': False,
                'error': f"Failed to get users: {users_result['error']}"
            })
        
        users = users_result['users']
        results.append({'success': True, 'message': f'📊 Found {len(users)} users on site'})
        
        # Find users by emails
        results.append({'success': True, 'message': f'🔍 Looking up {len(emails)} user(s) by email...'})
        
        user_lookup_results = find_users_by_emails(users, emails)
        
        found_users = []
        not_found_users = []
        
        for email, user in user_lookup_results.items():
            if user:
                found_users.append({
                    'email': email,
                    'luid': user['id'],
                    'name': user.get('name', 'Unknown'),
                    'user': user
                })
            else:
                not_found_users.append(email)
        
        # Report lookup results
        if found_users:
            results.append({'success': True, 'message': f'✅ Found {len(found_users)} user(s)'})
        
        if not_found_users:
            results.append({'success': False, 'message': f'❌ Not found: {", ".join(not_found_users)}'})
        
        if not found_users:
            return jsonify({
                'success': False,
                'error': 'No users found. Cannot proceed with preferences update.'
            })
        
        # Update preferences for each found user
        results.append({'success': True, 'message': f'⚙️ Updating preferences for {len(found_users)} user(s)...'})
        
        successful_updates = []
        failed_updates = []
        
        for i, user_info in enumerate(found_users, 1):
            email = user_info['email']
            user_luid = user_info['luid']
            user_name = user_info['name']
            
            results.append({'success': True, 'message': f'[{i}/{len(found_users)}] 🔄 Updating {user_name} ({email})...'})
            
            try:
                update_result = update_pulse_preferences(
                    server_url, auth_token, user_luid, preferences, current_user_id
                )
                
                if update_result['success']:
                    successful_updates.append(user_info)
                    results.append({'success': True, 'message': f'[{i}/{len(found_users)}] ✅ {user_name} - preferences updated successfully'})
                else:
                    failed_updates.append(user_info)
                    results.append({'success': False, 'message': f'[{i}/{len(found_users)}] ❌ {user_name} - {update_result["error"]}'})
                
            except Exception as e:
                failed_updates.append(user_info)
                results.append({'success': False, 'message': f'[{i}/{len(found_users)}] ❌ {user_name} - Exception: {str(e)}'})
        
        # Final summary
        results.append({'success': True, 'message': '=' * 60})
        results.append({'success': True, 'message': '📊 UPDATE SUMMARY'})
        results.append({'success': True, 'message': '=' * 60})
        results.append({'success': True, 'message': f'✅ Successful updates: {len(successful_updates)}'})
        results.append({'success': True, 'message': f'❌ Failed updates: {len(failed_updates)}'})
        results.append({'success': True, 'message': f'👥 Total processed: {len(found_users)}'})
        
        if successful_updates:
            results.append({'success': True, 'message': '✅ Successfully updated:'})
            for user_info in successful_updates:
                results.append({'success': True, 'message': f'   • {user_info["name"]} ({user_info["email"]})'})
        
        if failed_updates:
            results.append({'success': True, 'message': '❌ Failed to update:'})
            for user_info in failed_updates:
                results.append({'success': False, 'message': f'   • {user_info["name"]} ({user_info["email"]})'})
        
        if not_found_users:
            results.append({'success': True, 'message': '⚠️ Users not found (skipped):'})
            for email in not_found_users:
                results.append({'success': True, 'message': f'   • {email}'})
        
        results.append({'success': True, 'message': '🎉 Preferences update completed!'})
        
        # Summary for response
        summary = f"Updated preferences for {len(successful_updates)}/{len(found_users)} users"
        if not_found_users:
            summary += f" ({len(not_found_users)} not found)"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'successful_updates': len(successful_updates),
            'failed_updates': len(failed_updates),
            'not_found_users': len(not_found_users)
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}'
        })

@app.route('/check-certified-metrics', methods=['POST'])
def check_certified_metrics():
    """Check certified metrics and optionally remove certifications"""
    try:
        data = request.json
        results = []
        
        # Extract form data
        server_url = data.get('server_url', '').rstrip('/')
        api_version = data.get('api_version', '3.26')
        site_content_url = data.get('site_content_url', '')
        auth_method = data.get('auth_method')
        group_name = data.get('group_name', '').strip()
        remove_non_group_certs = data.get('remove_non_group_certs') == 'true'
        
        # Authentication data
        username = data.get('username')
        password = data.get('password')
        pat_name = data.get('pat_name')
        pat_token = data.get('pat_token')
        
        # Validate required fields
        if not all([server_url, auth_method]):
            return jsonify({
                'success': False,
                'error': 'Missing required fields: server_url and auth_method are required'
            })
        
        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Server...'})
        
        auth_result = authenticate_tableau_rest(
            server_url, api_version, site_content_url, auth_method,
            username, password, pat_name, pat_token
        )
        
        if not auth_result['success']:
            return jsonify({
                'success': False,
                'error': f"Authentication failed: {auth_result['error']}"
            })
        
        auth_token = auth_result['auth_token']
        site_id = auth_result['site_id']
        
        results.append({'success': True, 'message': '✅ Authentication successful!'})
        
        # Get all groups
        results.append({'success': True, 'message': '👥 Getting all groups...'})
        groups_result = get_all_groups_rest(server_url, auth_token, site_id, api_version)
        
        if not groups_result['success']:
            return jsonify({
                'success': False,
                'error': f"Failed to get groups: {groups_result['error']}"
            })
        
        all_groups = groups_result['groups']
        results.append({'success': True, 'message': f'✅ Found {len(all_groups)} groups on the site'})
        
        # Look up group ID from group name if provided
        group_id = None
        group_users = []
        if group_name:
            results.append({'success': True, 'message': f'🔍 Looking up group: {group_name}...'})
            
            # Find group by name (case-insensitive)
            matching_group = None
            for group in all_groups:
                if group['name'].lower() == group_name.lower():
                    matching_group = group
                    break
            
            if not matching_group:
                return jsonify({
                    'success': False,
                    'error': f"Group '{group_name}' not found. Please check the group name and try again."
                })
            
            group_id = matching_group['id']
            results.append({'success': True, 'message': f'✅ Found group: {matching_group["name"]} (ID: {group_id})'})
            
            # Get users in the specified group
            results.append({'success': True, 'message': f'👥 Getting users in group "{matching_group["name"]}"...'})
            users_result = get_users_in_group_rest(server_url, auth_token, site_id, group_id, api_version)
            
            if not users_result['success']:
                return jsonify({
                    'success': False,
                    'error': f"Failed to get group users: {users_result['error']}"
                })
            
            group_users = users_result['users']
            results.append({'success': True, 'message': f'✅ Found {len(group_users)} users in group "{matching_group["name"]}"'})
        
        # Get metric definitions
        results.append({'success': True, 'message': '📊 Getting metric definitions...'})
        definitions_result = get_metric_definitions_rest(server_url, auth_token)
        
        if not definitions_result['success']:
            return jsonify({
                'success': False,
                'error': f"Failed to get metric definitions: {definitions_result['error']}"
            })
        
        total_defs = definitions_result['total_definitions']
        certified_count = definitions_result['certified_count']
        uncertified_count = definitions_result['uncertified_count']
        definitions = definitions_result['definitions']
        
        results.append({'success': True, 'message': f'📊 Found {total_defs} metric definitions'})
        results.append({'success': True, 'message': f'✅ Certified: {certified_count}'})
        results.append({'success': True, 'message': f'❌ Uncertified: {uncertified_count}'})
        
        # Find metrics certified by group members vs non-group members
        if group_name and group_users:
            group_luids = {user.get('id', '') for user in group_users}
            group_certified = [d for d in definitions if d.get('certified', False) and d.get('certified_by_luid', '') in group_luids]
            non_group_certified = [d for d in definitions if d.get('certified', False) and d.get('certified_by_luid', '') not in group_luids]
            
            results.append({'success': True, 'message': f'👥 Certified by group members: {len(group_certified)}'})
            results.append({'success': True, 'message': f'⚠️ Certified by non-group members: {len(non_group_certified)}'})
            
            # List certified metrics
            results.append({'success': True, 'message': '\n📋 CERTIFIED METRICS:'})
            results.append({'success': True, 'message': '=' * 60})
            
            for definition in [d for d in definitions if d.get('certified', False)]:
                certifier_luid = definition.get('certified_by_luid', '')
                group_status = "✅ IN GROUP" if certifier_luid in group_luids else "❌ NOT IN GROUP"
                
                results.append({
                    'success': True,
                    'message': f"📊 {definition['name']}",
                    'metadata': {
                        'id': definition['id'],
                        'certified_by': definition['certified_by'],
                        'group_status': group_status,
                        'certified_at': definition.get('certified_at', ''),
                        'in_group': certifier_luid in group_luids
                    }
                })
            
            # Remove certifications if requested
            if remove_non_group_certs and non_group_certified:
                results.append({'success': True, 'message': f'\n🗑️ Removing {len(non_group_certified)} certifications from non-group members...'})
                
                success_count = 0
                for definition in non_group_certified:
                    remove_result = remove_certification_rest(server_url, auth_token, definition['id'])
                    if remove_result['success']:
                        results.append({'success': True, 'message': f"✅ Removed certification from: {definition['name']}"})
                        success_count += 1
                    else:
                        results.append({'success': False, 'message': f"❌ Failed to remove certification from: {definition['name']}"})
                
                results.append({'success': True, 'message': f'\n📊 Removed {success_count}/{len(non_group_certified)} certifications'})
        else:
            # List all certified metrics without group filtering
            results.append({'success': True, 'message': '\n📋 CERTIFIED METRICS:'})
            results.append({'success': True, 'message': '=' * 60})
            
            for definition in [d for d in definitions if d.get('certified', False)]:
                results.append({
                    'success': True,
                    'message': f"📊 {definition['name']}",
                    'metadata': {
                        'id': definition['id'],
                        'certified_by': definition['certified_by'],
                        'certified_at': definition.get('certified_at', '')
                    }
                })
        
        # Summary
        summary = f"Found {total_defs} metric definitions ({certified_count} certified, {uncertified_count} uncertified)"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'groups': all_groups,
            'total_definitions': total_defs,
            'certified_count': certified_count,
            'uncertified_count': uncertified_count
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}'
        })

@app.route('/bulk-create-scoped-metrics', methods=['POST'])
def bulk_create_scoped_metrics():
    """Create multiple scoped metrics from CSV: dimension name, filter values (comma-sep), followers (comma-sep emails)"""
    try:
        results = []
        
        # Check if this is a CSV file upload
        if 'csv_file' in request.files:
            # CSV Upload Mode
            csv_file = request.files['csv_file']
            
            if csv_file.filename == '':
                return jsonify({'success': False, 'error': 'No CSV file selected'}), 400
            
            # Extract form data from multipart
            server_url = request.form.get('server_url', '').rstrip('/')
            api_version = request.form.get('api_version', '3.26')
            site_content_url = request.form.get('site_content_url', '')
            auth_method = request.form.get('auth_method')
            source_metric_id = request.form.get('source_metric_id', '').strip()
            
            # Authentication data
            username = request.form.get('username')
            password = request.form.get('password')
            pat_name = request.form.get('pat_name')
            pat_token = request.form.get('pat_token')
            
            # Parse CSV
            csv_content = csv_file.read().decode('utf-8')
            csv_reader = csv.reader(io.StringIO(csv_content))
            rows = list(csv_reader)
            
            if not rows:
                return jsonify({'success': False, 'error': 'CSV file is empty'}), 400
            
            # Check if first row looks like a header
            first_row = rows[0]
            if len(first_row) >= 2 and any(keyword in first_row[0].lower() for keyword in ['dimension', 'name', 'field', 'column']):
                rows = rows[1:]  # Skip header
            
            # Parse CSV rows into metric definitions
            metric_definitions = []
            for row_num, row in enumerate(rows, start=1):
                if len(row) < 2:
                    return jsonify({
                        'success': False,
                        'error': f'Row {row_num} must have at least 2 columns: dimension name and filter values'
                    }), 400
                
                dimension_name = row[0].strip()
                filter_values_text = row[1].strip()
                followers_text = row[2].strip() if len(row) > 2 else ''
                
                if not dimension_name or not filter_values_text:
                    return jsonify({
                        'success': False,
                        'error': f'Row {row_num} has empty dimension name or filter values'
                    }), 400
                
                # Parse comma-separated filter values
                filter_values = [v.strip() for v in filter_values_text.split(',') if v.strip()]
                
                # Parse comma-separated follower emails
                followers = [f.strip() for f in followers_text.split(',') if f.strip()]
                
                metric_definitions.append({
                    'dimension_name': dimension_name,
                    'filter_values': filter_values,
                    'followers': followers
                })
            
            if not metric_definitions:
                return jsonify({'success': False, 'error': 'No valid data rows found in CSV'}), 400
                
        else:
            # Legacy JSON Mode (manual form input)
            data = request.json
            
            server_url = data.get('server_url', '').rstrip('/')
            api_version = data.get('api_version', '3.26')
            site_content_url = data.get('site_content_url', '')
            auth_method = data.get('auth_method')
            source_metric_id = data.get('source_metric_id', '').strip()
            dimension_name = data.get('dimension_name', '').strip()
            dimension_values_raw = data.get('dimension_values', '').strip()
            
            # Authentication data
            username = data.get('username')
            password = data.get('password')
            pat_name = data.get('pat_name')
            pat_token = data.get('pat_token')
            
            # Validate required fields
            if not all([server_url, auth_method, source_metric_id, dimension_name, dimension_values_raw]):
                return jsonify({
                    'success': False,
                    'error': 'Missing required fields'
                })
            
            # Parse as single dimension values (legacy mode - one value per metric)
            dimension_values = [v.strip() for v in dimension_values_raw.split(',') if v.strip()]
            
            if not dimension_values:
                return jsonify({'success': False, 'error': 'No valid dimension values provided'})
            
            # Convert to metric definitions format (single filter value per metric, no followers)
            metric_definitions = [
                {
                    'dimension_name': dimension_name,
                    'filter_values': [value],
                    'followers': []
                }
                for value in dimension_values
            ]
        
        # Validate common required fields
        if not all([server_url, auth_method, source_metric_id]):
            return jsonify({
                'success': False,
                'error': 'Missing required fields: server_url, auth_method, and source_metric_id are required'
            })
        
        results.append({'success': True, 'message': f'🚀 Starting bulk scoped metric creation...'})
        results.append({'success': True, 'message': f'📊 Source Metric ID: {source_metric_id}'})
        results.append({'success': True, 'message': f'📋 Creating {len(metric_definitions)} scoped metric(s)'})
        
        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Server...'})
        
        auth_result = authenticate_tableau_rest(
            server_url, api_version, site_content_url, auth_method,
            username, password, pat_name, pat_token
        )
        
        if not auth_result['success']:
            return jsonify({
                'success': False,
                'error': f"Authentication failed: {auth_result['error']}"
            })
        
        auth_token = auth_result['auth_token']
        site_id = auth_result.get('site_id', '')
        results.append({'success': True, 'message': '✅ Authentication successful!'})
        
        # Get source metric details
        results.append({'success': True, 'message': f'📊 Retrieving source metric details...'})
        metric_result = get_metric_details_rest(server_url, auth_token, source_metric_id)
        
        if not metric_result['success']:
            return jsonify({
                'success': False,
                'error': f"Failed to get source metric: {metric_result['error']}"
            })
        
        source_metric = metric_result['metric']
        definition_id = source_metric.get('definition_id')
        source_specification = source_metric.get('specification', {})
        
        if not definition_id:
            return jsonify({
                'success': False,
                'error': 'Could not determine definition_id from source metric'
            })
        
        results.append({'success': True, 'message': f'✅ Retrieved source metric (Definition: {definition_id})'})
        
        # Get existing filters count from source metric
        existing_filters_count = len(source_specification.get('filters', []))
        results.append({'success': True, 'message': f'📋 Source metric has {existing_filters_count} existing filter(s)'})
        
        # Create scoped metrics from definitions
        created_count = 0
        failed_count = 0
        followers_added_count = 0
        followers_failed_count = 0
        
        results.append({'success': True, 'message': f'\n🔄 Creating scoped metrics...'})
        
        for i, metric_def in enumerate(metric_definitions, 1):
            try:
                dimension_name = metric_def['dimension_name']
                filter_values = metric_def['filter_values']
                followers = metric_def['followers']
                
                # Deep copy the source specification to avoid any reference issues
                new_specification = copy.deepcopy(source_specification)
                
                # Get existing filters (or empty list if none)
                new_filters = new_specification.get('filters', [])
                
                # Add a filter for this dimension with ALL the specified values
                # Using OPERATOR_IN for multiple values, OPERATOR_EQUAL for single value
                if len(filter_values) == 1:
                    new_filter = {
                        "field": dimension_name,
                        "operator": "OPERATOR_EQUAL",
                        "categorical_values": [{"string_value": filter_values[0]}]
                    }
                else:
                    new_filter = {
                        "field": dimension_name,
                        "operator": "OPERATOR_IN",
                        "categorical_values": [{"string_value": val} for val in filter_values]
                    }
                
                new_filters.append(new_filter)
                
                # Update the specification with new filters
                new_specification['filters'] = new_filters
                
                # Remove comparison field entirely - it's not needed for getOrCreate
                if 'comparison' in new_specification:
                    del new_specification['comparison']
                
                # Create a readable description of the filter
                filter_desc = f"{dimension_name}={', '.join(filter_values)}"
                
                # Log what we're about to send (for debugging)
                print(f"Creating metric {i}/{len(metric_definitions)}: {filter_desc}")
                print(f"New specification: {json.dumps(new_specification, indent=2)}")
                
                # Create the scoped metric
                create_result = create_scoped_metric_rest(server_url, auth_token, definition_id, new_specification)
                
                if create_result['success']:
                    new_metric = create_result['metric']
                    new_metric_id = new_metric.get('id', 'Unknown')
                    is_newly_created = create_result.get('is_newly_created', False)
                    
                    # Show different message for newly created vs. already existing
                    status = "✨ Created" if is_newly_created else "✅ Found existing"
                    results.append({'success': True, 'message': f'[{i}/{len(metric_definitions)}] {status}: {filter_desc} (ID: {new_metric_id})'})
                    
                    created_count += 1
                    
                    # Add followers if specified
                    if followers:
                        results.append({'success': True, 'message': f'  👥 Adding {len(followers)} follower(s)...'})
                        
                        try:
                            # Look up user IDs from emails
                            user_ids = []
                            for email in followers:
                                try:
                                    user_id = get_user_id_by_email(server_url, auth_token, site_id, email)
                                    user_ids.append(user_id)
                                except ValueError as e:
                                    results.append({'success': False, 'message': f'  ⚠️  Could not find user: {email}'})
                            
                            # Add followers to the metric
                            if user_ids:
                                # Get existing followers to avoid duplicates
                                existing_followers = get_metric_followers(server_url, auth_token, new_metric_id)
                                new_followers = [uid for uid in user_ids if uid not in existing_followers]
                                
                                if new_followers:
                                    follower_result = batch_create_subscriptions(server_url, auth_token, new_metric_id, new_followers)
                                    if follower_result['success']:
                                        results.append({'success': True, 'message': f'  ✅ Added {len(new_followers)} follower(s)'})
                                        followers_added_count += len(new_followers)
                                    else:
                                        results.append({'success': False, 'message': f'  ❌ Failed to add followers: {follower_result["message"]}'})
                                        followers_failed_count += 1
                                else:
                                    results.append({'success': True, 'message': f'  ℹ️  All users already follow this metric'})
                        except Exception as follower_error:
                            results.append({'success': False, 'message': f'  ❌ Error adding followers: {str(follower_error)}'})
                            followers_failed_count += 1
                else:
                    error_msg = create_result.get('error', 'Unknown error')
                    api_response = create_result.get('response', '')
                    full_error = f"{error_msg}"
                    if api_response:
                        full_error += f" | API Response: {api_response}"
                    results.append({'success': False, 'message': f'[{i}/{len(metric_definitions)}] ❌ Failed: {filter_desc} - {full_error}'})
                    failed_count += 1
                    print(f"Failed to create metric: {full_error}")
                    
            except Exception as e:
                tb = traceback.format_exc()
                print(f"Exception creating metric {i}: {tb}")
                results.append({'success': False, 'message': f'[{i}/{len(metric_definitions)}] ❌ Error: {str(e)}'})
                failed_count += 1
        
        # Summary
        results.append({'success': True, 'message': '\n📊 SUMMARY'})
        results.append({'success': True, 'message': '=' * 60})
        results.append({'success': True, 'message': f'✅ Metrics processed: {created_count}'})
        results.append({'success': True, 'message': f'❌ Metrics failed: {failed_count}'})
        results.append({'success': True, 'message': f'📊 Total attempted: {len(metric_definitions)}'})
        
        if followers_added_count > 0:
            results.append({'success': True, 'message': f'👥 Followers added: {followers_added_count}'})
        
        if created_count > 0:
            success_rate = (created_count / len(metric_definitions)) * 100
            results.append({'success': True, 'message': f'📈 Success rate: {success_rate:.1f}%'})
        
        summary = f"Processed {created_count} scoped metrics successfully"
        if failed_count > 0:
            summary += f", {failed_count} failed"
        if followers_added_count > 0:
            summary += f", {followers_added_count} followers added"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'created_count': created_count,
            'failed_count': failed_count
        })
        
    except Exception as e:
        # Get full stack trace
        tb_str = traceback.format_exc()
        print(f"ERROR in bulk_create_scoped_metrics: {tb_str}")  # Log to console
        
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}',
            'traceback': tb_str,
            'error_type': type(e).__name__
        })

@app.route('/delete-scoped-metrics', methods=['POST'])
def delete_scoped_metrics():
    """Delete all non-default scoped metrics for a given definition."""
    try:
        data = request.get_json()

        server_url = data.get('server_url', '').strip().rstrip('/')
        api_version = data.get('api_version', '3.26').strip()
        site_content_url = data.get('site_content_url', '').strip()
        auth_method = data.get('auth_method', '').strip()
        source_metric_id = data.get('definition_id', '').strip()  # reusing field — passed as source metric ID
        username = data.get('username', '')
        password = data.get('password', '')
        pat_name = data.get('pat_name', '')
        pat_token = data.get('pat_token', '')

        if not all([server_url, auth_method, source_metric_id]):
            return jsonify({'success': False, 'error': 'server_url, auth_method, and definition_id are required'})

        results = []
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Server...'})

        auth_result = authenticate_tableau_rest(
            server_url, api_version, site_content_url, auth_method,
            username, password, pat_name, pat_token
        )
        if not auth_result['success']:
            return jsonify({'success': False, 'error': f"Authentication failed: {auth_result['error']}"})

        auth_token = auth_result['auth_token']
        results.append({'success': True, 'message': '✅ Authentication successful!'})

        # Resolve source metric ID -> definition ID
        results.append({'success': True, 'message': f'🔍 Resolving definition from metric {source_metric_id}...'})
        metric_result = get_metric_details_rest(server_url, auth_token, source_metric_id)
        if not metric_result['success']:
            return jsonify({'success': False, 'error': f"Could not resolve metric: {metric_result['error']}"})
        definition_id = metric_result['metric'].get('definition_id')
        if not definition_id:
            return jsonify({'success': False, 'error': 'Could not determine definition_id from the given metric'})
        results.append({'success': True, 'message': f'📋 Definition ID: {definition_id}'})
        results.append({'success': True, 'message': f'🔍 Fetching all metrics for definition...'})

        metrics_result = get_all_metrics_for_definition_rest(server_url, auth_token, definition_id, exclude_metrics_without_followers=False)
        if not metrics_result['success']:
            return jsonify({'success': False, 'error': f"Failed to fetch metrics: {metrics_result['error']}"})

        all_metrics = metrics_result['metrics']
        scoped = [m for m in all_metrics if not m.get('is_default', False)]
        results.append({'success': True, 'message': f'📊 Found {len(all_metrics)} total metric(s), {len(scoped)} scoped (non-default) to delete'})

        if not scoped:
            results.append({'success': True, 'message': '✅ Nothing to delete — no scoped metrics found'})
            return jsonify({'success': True, 'results': results})

        deleted = 0
        failed = 0
        for metric in scoped:
            metric_id = metric.get('id') or metric.get('metadata', {}).get('id')
            name = metric.get('name') or metric.get('metadata', {}).get('name') or metric_id
            if not metric_id:
                results.append({'success': False, 'message': f'⚠️ Skipped metric with no ID: {name}'})
                failed += 1
                continue
            del_result = delete_metric_rest(server_url, auth_token, metric_id)
            if del_result['success']:
                results.append({'success': True, 'message': f'🗑️ Deleted: {name} ({metric_id})'})
                deleted += 1
            else:
                results.append({'success': False, 'message': f'❌ Failed to delete {name} ({metric_id}): {del_result.get("error", "unknown error")}'})
                failed += 1

        results.append({'success': True, 'message': f'✅ Done — {deleted} deleted, {failed} failed'})
        return jsonify({'success': True, 'results': results})

    except Exception as e:
        tb_str = traceback.format_exc()
        print(f"ERROR in delete_scoped_metrics: {tb_str}")
        return jsonify({'success': False, 'error': f'Unexpected error: {str(e)}'})


@app.route('/pulse-analytics', methods=['POST'])
def pulse_analytics():
    """Generate analytics about Pulse metrics, followers, definitions, and datasources"""
    data = request.json

    server_url = data.get('server_url', '').rstrip('/')
    api_version = data.get('api_version', '3.26')
    site_content_url = data.get('site_content_url', '')
    auth_method = data.get('auth_method')
    username = data.get('username')
    password = data.get('password')
    pat_name = data.get('pat_name')
    pat_token = data.get('pat_token')

    def generate():
        def emit(msg, success=True):
            yield _ndjson_line({'type': 'progress', 'success': success, 'message': msg})

        def emit_error(msg):
            yield _ndjson_line({'type': 'error', 'success': False, 'error': msg})

        try:
            if not all([server_url, auth_method]):
                yield from emit_error('Missing required fields: server_url and auth_method are required')
                return

            yield from emit('🚀 Starting Pulse Analytics...')
            yield from emit('🔐 Authenticating with Tableau Server...')

            auth_result = authenticate_tableau_rest(
                server_url, api_version, site_content_url, auth_method,
                username, password, pat_name, pat_token
            )

            if not auth_result['success']:
                yield from emit_error(f"Authentication failed: {auth_result['error']}")
                return

            auth_token = auth_result['auth_token']
            site_id = auth_result.get('site_id', '')
            yield from emit('✅ Authentication successful!')

            yield from emit('🗄️ Retrieving datasource names...')
            datasources_result = get_all_datasources_rest(server_url, auth_token, site_id, api_version)
            datasource_id_to_name = {}
            if datasources_result['success']:
                datasource_id_to_name = datasources_result['datasources']
                yield from emit(f'✅ Found {len(datasource_id_to_name)} datasources')
            else:
                yield from emit(f'⚠️  Could not retrieve datasource names: {datasources_result.get("error")}')

            yield from emit('📊 Retrieving all metric definitions...')
            definitions_result = get_metric_definitions_rest(server_url, auth_token)
            if not definitions_result['success']:
                yield from emit_error(f"Failed to get definitions: {definitions_result['error']}")
                return
            definitions = definitions_result.get('definitions', [])
            yield from emit(f'✅ Found {len(definitions)} metric definitions')

            yield from emit('👥 Retrieving all subscriptions...')
            subscriptions_result = get_all_subscriptions_rest(server_url, auth_token)
            if not subscriptions_result['success']:
                yield from emit_error(f"Failed to get subscriptions: {subscriptions_result['error']}")
                return
            all_subscriptions = subscriptions_result.get('subscriptions', [])
            yield from emit(f'✅ Found {len(all_subscriptions)} total subscriptions')

            # Extract unique metric IDs from subscriptions
            unique_metric_ids = set()
            for sub in all_subscriptions:
                metric_id = sub.get('metric_id')
                if metric_id:
                    unique_metric_ids.add(metric_id)
            yield from emit(f'✅ Found {len(unique_metric_ids)} unique metric IDs')

            # Fetch details for each unique metric, emitting progress as we go
            yield from emit(f'📊 Retrieving details for {len(unique_metric_ids)} metrics...')
            all_metrics = []
            definition_metrics_map = {}
            unique_metric_ids_list = list(unique_metric_ids)
            total = len(unique_metric_ids_list)

            for i, metric_id in enumerate(unique_metric_ids_list, 1):
                metric_result = get_metric_details_rest(server_url, auth_token, metric_id)
                if metric_result['success']:
                    metric = metric_result['metric']
                    all_metrics.append(metric)
                    def_id = metric.get('definition_id')
                    if def_id:
                        if def_id not in definition_metrics_map:
                            definition_metrics_map[def_id] = []
                        definition_metrics_map[def_id].append(metric)

                if i % 25 == 0 or i == total:
                    yield from emit(f'  Progress: {i}/{total} metrics retrieved...')

            yield from emit(f'✅ Retrieved {len(all_metrics)} metric details')
            yield from emit('🔍 Analyzing data...')

            # Build follower counts from subscriptions
            metric_follower_count = {}
            unique_followers = set()
            for sub in all_subscriptions:
                mid = sub.get('metric_id')
                user_id = sub.get('follower', {}).get('user_id')
                if mid:
                    metric_follower_count[mid] = metric_follower_count.get(mid, 0) + 1
                if user_id:
                    unique_followers.add(user_id)

            definition_id_to_name = {d.get('id'): d.get('name', 'Unnamed') for d in definitions}

            metrics_with_followers = []
            for metric in all_metrics:
                mid = metric.get('id')
                follower_count = metric_follower_count.get(mid, 0)
                definition_id = metric.get('definition_id')
                definition_name = definition_id_to_name.get(definition_id)
                if not definition_name:
                    metric_metadata = metric.get('metadata', {})
                    definition_name = metric_metadata.get('name') or metric_metadata.get('definition_name') or 'Unknown Definition'

                is_default = metric.get('is_default', False)
                metric_name = definition_name
                if is_default:
                    metric_name += ' (Default)'
                elif metric.get('specification', {}).get('filters', []):
                    metric_name += ' (Scoped)'

                metrics_with_followers.append({
                    'id': mid,
                    'name': metric_name,
                    'definition_id': definition_id,
                    'definition_name': definition_name,
                    'follower_count': follower_count,
                    'is_default': is_default
                })

            top_metrics = sorted(metrics_with_followers, key=lambda x: x['follower_count'], reverse=True)[:10]

            definition_analytics = []
            datasource_usage = {}
            for definition in definitions:
                def_id = definition.get('id', 'Unknown')
                def_name = definition.get('name', 'Unnamed')

                def_datasource_id = None
                if 'specification' in definition and 'datasource' in definition['specification']:
                    spec_ds = definition['specification']['datasource']
                    if isinstance(spec_ds, dict):
                        def_datasource_id = spec_ds.get('id') or spec_ds.get('luid')
                    else:
                        def_datasource_id = str(spec_ds)
                if not def_datasource_id and 'datasource' in definition and definition['datasource']:
                    if isinstance(definition['datasource'], dict):
                        def_datasource_id = definition['datasource'].get('id') or definition['datasource'].get('luid')
                    else:
                        def_datasource_id = str(definition['datasource'])
                if not def_datasource_id:
                    def_datasource_id = definition.get('datasource_id', 'Unknown')

                is_certified = definition.get('certified', False)
                def_metrics = definition_metrics_map.get(def_id, [])
                total_followers = sum(metric_follower_count.get(m.get('id'), 0) for m in def_metrics)

                definition_analytics.append({
                    'id': def_id,
                    'name': def_name,
                    'datasource_id': def_datasource_id,
                    'is_certified': is_certified,
                    'metric_count': len(def_metrics),
                    'total_followers': total_followers
                })

                if def_datasource_id and def_datasource_id != 'Unknown':
                    if def_datasource_id not in datasource_usage:
                        datasource_usage[def_datasource_id] = {'definition_count': 0, 'metric_count': 0, 'follower_count': 0}
                    datasource_usage[def_datasource_id]['definition_count'] += 1
                    datasource_usage[def_datasource_id]['metric_count'] += len(def_metrics)
                    datasource_usage[def_datasource_id]['follower_count'] += total_followers

            top_definitions = sorted(definition_analytics, key=lambda x: x['total_followers'], reverse=True)[:10]
            top_datasources = sorted(
                [{'id': ds_id, 'name': datasource_id_to_name.get(ds_id, ds_id), **stats} for ds_id, stats in datasource_usage.items()],
                key=lambda x: x['follower_count'],
                reverse=True
            )[:10]

            yield from emit('✅ Analysis complete!')

            analytics_data = {
                'summary': {
                    'total_definitions': len(definitions),
                    'total_metrics': len(all_metrics),
                    'total_subscriptions': len(all_subscriptions),
                    'unique_followers': len(unique_followers),
                    'certified_definitions': sum(1 for d in definitions if d.get('certified', False)),
                    'unique_datasources': len(datasource_usage)
                },
                'top_metrics': top_metrics,
                'top_definitions': top_definitions,
                'top_datasources': top_datasources,
                'definition_details': definition_analytics
            }

            yield _ndjson_line({
                'type': 'complete',
                'success': True,
                'analytics': analytics_data,
                'summary': f"✅ Analytics generated successfully! Found {len(definitions)} definitions, {len(all_metrics)} metrics, {len(all_subscriptions)} subscriptions from {len(unique_followers)} unique users"
            })

        except Exception as e:
            tb_str = traceback.format_exc()
            print(f"ERROR in pulse_analytics: {tb_str}")
            yield _ndjson_line({
                'type': 'error',
                'success': False,
                'error': f'Unexpected error: {str(e)}',
                'traceback': tb_str,
                'error_type': type(e).__name__
            })

    return Response(stream_with_context(generate()), mimetype='application/x-ndjson')

@app.route('/export-definitions', methods=['POST'])
def export_definitions():
    """Export Pulse metric definitions to CSV with configurable detail level"""
    try:
        data = request.json
        results = []
        
        # Extract form data
        server_url = data.get('server_url', '').rstrip('/')
        api_version = data.get('api_version', '3.26')
        site_content_url = data.get('site_content_url', '')
        auth_method = data.get('auth_method')
        export_mode = data.get('export_mode', 'basic')  # 'basic' or 'verbose'
        
        # Authentication data
        username = data.get('username')
        password = data.get('password')
        pat_name = data.get('pat_name')
        pat_token = data.get('pat_token')
        
        # Validate required fields
        if not all([server_url, auth_method]):
            return jsonify({
                'success': False,
                'error': 'Missing required fields: server_url and auth_method are required'
            })
        
        results.append({'success': True, 'message': '🚀 Starting Definition Export...'})
        results.append({'success': True, 'message': f'📋 Export mode: {export_mode.upper()}'})

        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Server...'})

        try:
            if auth_method == 'pat':
                auth_token, site_id, _ = sign_in_rest(
                    server_url, site_content_url, pat_name=pat_name, pat_secret=pat_token
                )
            else:
                auth_token, site_id, _ = sign_in_rest(
                    server_url, site_content_url, username=username, password=password
                )
        except Exception as e:
            return jsonify({
                'success': False,
                'error': f"Authentication failed: {str(e)}"
            })
        results.append({'success': True, 'message': '✅ Authentication successful!'})
        
        # Get all definitions
        results.append({'success': True, 'message': '📊 Fetching metric definitions...'})
        
        definitions_url = f"{server_url}/api/-/pulse/definitions?page_size=1000"
        headers = {'X-Tableau-Auth': auth_token, 'Accept': 'application/json'}
        
        response = requests.get(definitions_url, headers=headers, verify=True, timeout=30)
        
        if response.status_code != 200:
            return jsonify({
                'success': False,
                'error': f"Failed to fetch definitions: {response.status_code}"
            })
        
        definitions_data = response.json()
        definitions = (definitions_data.get('metric_definitions', []) or 
                      definitions_data.get('definitions', []) or [])
        
        results.append({'success': True, 'message': f'✅ Found {len(definitions)} definitions'})
        
        # Get datasource names for mapping
        results.append({'success': True, 'message': '🗄️ Fetching datasource names...'})
        datasources_result = get_all_datasources_rest(server_url, auth_token, site_id, api_version)
        datasource_map = {}
        if datasources_result['success']:
            datasource_map = datasources_result.get('datasources', {})
            results.append({'success': True, 'message': f'  ✅ Found {len(datasource_map)} datasources for name lookup'})
        else:
            results.append({'success': False, 'message': f'  ⚠️ Could not fetch datasources: {datasources_result.get("error", "Unknown error")}'})
        
        # Process definitions and build CSV data
        results.append({'success': True, 'message': '📝 Processing definitions...'})
        
        csv_rows = []
        basic_count = 0
        viz_state_count = 0
        
        for definition in definitions:
            metadata = definition.get('metadata', {})
            spec = definition.get('specification', {})
            extension_opts = definition.get('extension_options', {})
            representation_opts = definition.get('representation_options', {})
            insights_opts = definition.get('insights_options', {})
            comparisons = definition.get('comparisons', {})
            certification = definition.get('certification', {})
            
            # Determine definition type
            is_viz_state = 'viz_state_specification' in spec
            if is_viz_state:
                viz_state_count += 1
            else:
                basic_count += 1
            
            # Get basic_specification or empty dict
            basic_spec = spec.get('basic_specification', {})
            
            # Get datasource info
            datasource_info = spec.get('datasource', {})
            datasource_id = datasource_info.get('id', '') if isinstance(datasource_info, dict) else str(datasource_info)
            datasource_name = datasource_map.get(datasource_id, '')
            
            # If not found in map, try querying the datasource directly by LUID
            if not datasource_name and datasource_id:
                try:
                    ds_url = f"{server_url}/api/{api_version}/sites/{site_id}/datasources/{datasource_id}"
                    ds_response = requests.get(ds_url, headers=headers, verify=True, timeout=10)
                    if ds_response.status_code == 200:
                        ds_data = ds_response.json()
                        datasource_name = ds_data.get('datasource', {}).get('name', '')
                        # Cache it for future lookups
                        if datasource_name:
                            datasource_map[datasource_id] = datasource_name
                except Exception as e:
                    print(f"DEBUG: Failed to lookup datasource {datasource_id}: {str(e)}")
            
            # If still no name found, use the ID as fallback
            if not datasource_name:
                datasource_name = datasource_id if datasource_id else 'Unknown'
            
            # Build row based on mode and type - Datasource Name first, then Name, then core fields
            row = {
                'Datasource Name': datasource_name,
                'Name': metadata.get('name', '')
            }
            
            # For basic definitions (not viz-state), add measure, time dimension, filters
            if not is_viz_state:
                # Measure
                measure = basic_spec.get('measure', {})
                aggregation = measure.get('aggregation', '')
                measure_field = measure.get('field', '')
                row['Measure'] = f"{aggregation}({measure_field})" if measure_field else aggregation
                
                # Time Dimension
                time_dim = basic_spec.get('time_dimension', {})
                row['Time Dimension'] = time_dim.get('field', '')
                
                # Filters
                filters = basic_spec.get('filters', [])
                filter_strs = []
                for f in filters:
                    field = f.get('field', '')
                    operator = f.get('operator', '').replace('OPERATOR_', '')
                    values = f.get('categorical_values', [])
                    value_strs = [v.get('string_value', '') for v in values]
                    filter_strs.append(f"{field} {operator} {', '.join(value_strs)}")
                row['Definitional Filters'] = ' | '.join(filter_strs) if filter_strs else ''
            else:
                # For viz-state, leave these empty
                row['Measure'] = '(Viz State)'
                row['Time Dimension'] = '(Viz State)'
                row['Definitional Filters'] = '(Viz State)'
            
            # Add type and ID after the core fields
            row['Type'] = 'Viz State' if is_viz_state else 'Basic'
            row['Definition ID'] = metadata.get('id', '')
            
            # Verbose fields (always include for both types)
            if export_mode == 'verbose':
                row['Description'] = metadata.get('description', '')
                row['Datasource ID'] = datasource_id
                row['Is Running Total'] = str(spec.get('is_running_total', False))
                
                # Extension options
                row['Allowed Dimensions'] = ', '.join(extension_opts.get('allowed_dimensions', []))
                row['Allowed Granularities'] = ', '.join(extension_opts.get('allowed_granularities', []))
                row['Offset From Today'] = str(extension_opts.get('offset_from_today', 0))
                row['Use Dynamic Offset'] = str(extension_opts.get('use_dynamic_offset', False))
                
                # Representation options
                row['Number Format'] = representation_opts.get('type', '').replace('NUMBER_FORMAT_TYPE_', '')
                row['Sentiment Type'] = representation_opts.get('sentiment_type', '').replace('SENTIMENT_TYPE_', '')
                row['Number Units'] = representation_opts.get('number_units', {}).get('singular_noun', '') if isinstance(representation_opts.get('number_units'), dict) else ''
                
                # Insights
                row['Show Insights'] = str(insights_opts.get('show_insights', True))
                
                # Comparisons
                comp_list = comparisons.get('comparisons', [])
                comp_strs = []
                for c in comp_list:
                    comp_type = c.get('comparison', '').replace('COMPARISON_', '')
                    comp_strs.append(comp_type)
                row['Comparisons'] = ', '.join(comp_strs) if comp_strs else ''
                
                # Certification
                row['Is Certified'] = str(certification.get('is_certified', False))
                row['Certification Note'] = certification.get('note', '')
                
                # Related links
                related_links = definition.get('related_links', [])
                row['Related Links Count'] = str(len(related_links))
                
                # Goals
                goals = definition.get('datasource_goals', [])
                row['Goals Count'] = str(len(goals))
                
                # Metadata timestamps
                row['Created At'] = metadata.get('created_at', '')
                row['Modified At'] = metadata.get('modified_at', '')
            
            csv_rows.append(row)
        
        results.append({'success': True, 'message': f'  📊 Basic definitions: {basic_count}'})
        results.append({'success': True, 'message': f'  🎨 Viz State definitions: {viz_state_count}'})
        
        # Generate CSV content
        results.append({'success': True, 'message': '📄 Generating CSV...'})
        
        if not csv_rows:
            return jsonify({
                'success': True,
                'results': results,
                'summary': 'No definitions found',
                'csv_data': [],
                'csv_content': ''
            })
        
        # Get column headers from first row
        fieldnames = list(csv_rows[0].keys())
        
        # Create CSV content
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=fieldnames, delimiter='\t')
        writer.writeheader()
        for row in csv_rows:
            writer.writerow(row)
        
        csv_content = output.getvalue()
        
        # Also save to file
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        csv_filename = f"pulse_definitions_{export_mode}_{timestamp}.csv"
        csv_path = os.path.join(os.path.dirname(__file__), csv_filename)
        
        try:
            with open(csv_path, 'w', newline='', encoding='utf-8') as f:
                f.write(csv_content)
            results.append({'success': True, 'message': f'💾 Saved to: {csv_filename}'})
        except Exception as e:
            results.append({'success': False, 'message': f'⚠️ Could not save file: {str(e)}'})
        
        results.append({'success': True, 'message': '\n✅ Export complete!'})
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': f"Exported {len(csv_rows)} definitions ({basic_count} basic, {viz_state_count} viz-state)",
            'csv_data': csv_rows,
            'csv_columns': fieldnames,  # Ordered column names for UI table
            'csv_content': csv_content,
            'csv_filename': csv_filename,
            'export_mode': export_mode
        })
        
    except Exception as e:
        tb_str = traceback.format_exc()
        print(f"ERROR in export_definitions: {tb_str}")
        
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}',
            'traceback': tb_str,
            'error_type': type(e).__name__
        })

def tcm_event_time_sort_key(event):
    """Newest instants first, stable invalid tail; keep in sync with tcmEventInstant.

    Accept YYYY-MM-DDTHH:mm:ss[.1-6 digits][Z|±HH:mm], with naive times as UTC.
    Sort at millisecond precision without rewriting source text.
    """
    value = event.get('event_time', '')
    if not re.fullmatch(
        r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
        r'(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])?', value
    ):
        return (1, 0)
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return (1, 0)
    offset = parsed.utcoffset() or timedelta(0)
    milliseconds = ((parsed.toordinal() * 86400 + parsed.hour * 3600 + parsed.minute * 60
                     + parsed.second) * 1000 + parsed.microsecond // 1000
                    - (offset.days * 86400 + offset.seconds) * 1000)
    return (0, -milliseconds)


@app.route('/tcm-activity-logs', methods=['POST'])
def tcm_activity_logs():
    """Fetch Tableau Cloud Manager activity logs for a site"""
    try:
        data = request.json
        results = []
        publish_datasources = data.get('publish_datasources') == 'on' or data.get('publish_datasources') == True
        publication_status = 'blocked' if publish_datasources else 'not_requested'
        publication_message = None
        
        # Extract form data
        tcm_uri = data.get('tcm_uri', '').rstrip('/')
        pat_token = data.get('pat_token', '').strip()
        site_luid = data.get('site_luid', '').strip()
        
        # Tableau credentials for Pulse API lookups
        tableau_server = data.get('tableau_server', '').rstrip('/')
        tableau_site_id = data.get('tableau_site_id', '').strip()
        tableau_pat_name = data.get('tableau_pat_name', '').strip()
        tableau_pat_token = data.get('tableau_pat_token', '').strip()
        
        # Date range selection
        date_range_type = data.get('date_range_type', 'last_7_days')
        
        event_type = 'metric_subscription_change'  # Filter for subscription changes
        
        # Calculate date range based on selection
        if date_range_type == 'last_7_days':
            target_end_date = datetime.now()
            target_start_date = target_end_date - timedelta(days=7)
            date_label = 'Last 7 Days'
        else:  # custom
            start_date_str = data.get('start_date', '').strip()
            end_date_str = data.get('end_date', '').strip()
            
            if not start_date_str or not end_date_str:
                return jsonify({
                    'success': False,
                    'error': 'Custom date range requires both start and end dates'
                })
            
            try:
                target_start_date = datetime.strptime(start_date_str, '%Y-%m-%d')
                target_end_date = datetime.strptime(end_date_str, '%Y-%m-%d').replace(hour=23, minute=59, second=59)
                date_label = f'{start_date_str} to {end_date_str}'
            except ValueError as e:
                return jsonify({
                    'success': False,
                    'error': f'Invalid date format: {str(e)}'
                })
        
        # Validate required fields
        if not all([tcm_uri, pat_token, site_luid, tableau_server, tableau_site_id, tableau_pat_name, tableau_pat_token]):
            return jsonify({
                'success': False,
                'error': 'Missing required fields: all TCM and Tableau credentials are required'
            })
        
        results.append({'success': True, 'message': f'🚀 Starting Tableau Cloud Manager activity log retrieval...'})
        results.append({'success': True, 'message': f'📊 Site LUID: {site_luid}'})
        results.append({'success': True, 'message': f'📅 Fetching logs: {date_label}'})
        results.append({'success': True, 'message': f'🔍 Event type filter: {event_type}'})
        
        # Step 1: Login to TCM
        results.append({'success': True, 'message': '🔐 Authenticating with Tableau Cloud Manager...'})
        
        login_result = tcm_login(tcm_uri, pat_token)
        
        if not login_result['success']:
            return jsonify({
                'success': False,
                'error': f"TCM authentication failed: {login_result['error']}",
                'response': login_result.get('response', '')
            })
        
        session_token = login_result['session_token']
        tenant_id = login_result['tenant_id']
        
        results.append({'success': True, 'message': f'✅ Authentication successful! Tenant ID: {tenant_id}'})
        
        # Step 2: Split into 7-day chunks (TCM API limit)
        date_ranges = []
        current_start = target_start_date
        
        print(f"\nDEBUG: Splitting date range:")
        print(f"DEBUG: Start: {target_start_date}")
        print(f"DEBUG: End: {target_end_date}")
        print(f"DEBUG: Total days: {(target_end_date - target_start_date).days}")
        
        while current_start <= target_end_date:
            # Each chunk is maximum 7 days (but TCM counts inclusive, so use 6.999 days)
            chunk_end = min(current_start + timedelta(days=6, hours=23, minutes=59, seconds=59), target_end_date)
            
            # Make sure we don't create an empty range
            if chunk_end < current_start:
                break
            
            date_ranges.append({
                'start': current_start.strftime('%Y-%m-%dT%H:%M:%S'),
                'end': chunk_end.strftime('%Y-%m-%dT%H:%M:%S'),
                'label': f'{current_start.strftime("%b %d")} - {chunk_end.strftime("%b %d, %Y")}'
            })
            
            print(f"DEBUG: Chunk: {current_start.strftime('%Y-%m-%d')} to {chunk_end.strftime('%Y-%m-%d')}")
            
            # Move to next chunk (start day after previous chunk ended)
            current_start = chunk_end + timedelta(days=1)
            current_start = current_start.replace(hour=0, minute=0, second=0)
        
        results.append({'success': True, 'message': f'📅 Split into {len(date_ranges)} date range(s) (7-day API limit)'})
        
        print(f"\nDEBUG: Starting file path collection")
        print(f"DEBUG: Event type filter: {event_type}")
        print(f"DEBUG: Number of date ranges: {len(date_ranges)}")
        
        # Step 3: Fetch file paths from all date ranges
        all_file_paths = []
        retrieval_ranges = []
        path_ranges = {}
        
        for i, date_range in enumerate(date_ranges, 1):
            results.append({'success': True, 'message': f'📂 Range {i}/{len(date_ranges)}: {date_range["label"]}'})
            
            paths_result = tcm_get_activity_log_paths(
                tcm_uri, session_token, tenant_id, site_luid, 
                date_range['start'], date_range['end'], 
                event_type=event_type
            )
            
            range_state = {
                'event_type': event_type,
                'start': date_range['start'],
                'end': date_range['end'],
                'complete': paths_result['complete'],
                'warnings': paths_result['warnings']
            }
            retrieval_ranges.append(range_state)
            if not range_state['complete']:
                results.append({'success': False, 'message':
                    f'⚠️ Incomplete retrieval for {event_type} ({date_range["start"]} to {date_range["end"]}): '
                    + '; '.join(range_state['warnings'])})

            range_file_paths = paths_result['file_paths']
            for path in range_file_paths:
                path_ranges.setdefault(path, []).append(range_state)
            results.append({'success': True, 'message': f'  ✅ Found {len(range_file_paths)} file(s) for this range'})

        def ranges_complete(ranges):
            return bool(ranges) and all(state['complete'] for state in ranges)

        all_file_paths = list(path_ranges)
        retrieval_complete = ranges_complete(retrieval_ranges)
        
        print(f"\nDEBUG: Total file paths collected across all ranges: {len(all_file_paths)}")
        if all_file_paths:
            print(f"DEBUG: Sample file paths:")
            for fp in all_file_paths[:3]:
                if isinstance(fp, dict):
                    print(f"  - {fp.get('path', fp)}")
                else:
                    print(f"  - {fp}")
        
        if not all_file_paths:
            if retrieval_complete:
                summary = f'No {event_type} logs found for {date_label}'
                results.append({'success': True, 'message': summary})
            else:
                summary = 'Incomplete retrieval; recovered 0 files'
            if publish_datasources:
                publication_message = 'Publication blocked: retrieval must be complete and contain rows'
                results.append({'success': False, 'message': publication_message})
            
            return jsonify({
                'success': True,
                'results': results,
                'summary': summary,
                'file_count': 0,
                'log_count': 0,
                'failed_count': 0,
                'unique_users': 0,
                'unique_metrics': 0,
                'csv_file': None,
                'output_file': None,
                'events_data': [],
                'events_analyzed': 0,
                'hyper_file': None,
                'published_datasources': [],
                'retrieval_complete': retrieval_complete,
                'retrieval_status': 'complete' if retrieval_complete else 'incomplete',
                'retrieval_ranges': retrieval_ranges,
                'publication_status': publication_status,
                'publication_message': publication_message
            })
        
        results.append({'success': True, 'message': f'\n✅ Total files to download: {len(all_file_paths)}'})
        
        # Step 4: Get download URLs (POST request)
        results.append({'success': True, 'message': f'🔗 Getting download URLs for {len(all_file_paths)} file(s)...'})
        
        urls_result = tcm_get_download_urls(tcm_uri, session_token, tenant_id, site_luid, all_file_paths)

        def mark_paths_incomplete(paths, warning):
            """Attribute file failures to every owning range, including shared files."""
            for path in paths:
                for state in path_ranges[path]:
                    state['complete'] = False
                    if warning not in state['warnings']:
                        state['warnings'].append(warning)
            results.append({'success': False, 'message': f'⚠️ Incomplete retrieval: {warning}'})

        files_by_path = {}
        if not urls_result['success']:
            mark_paths_incomplete(all_file_paths, f"Failed to get download URLs: {urls_result['error']}")
        else:
            response_data = urls_result['data']
            entries = response_data.get('files') if isinstance(response_data, dict) else None
            if not isinstance(entries, list):
                mark_paths_incomplete(all_file_paths, 'Missing or invalid download URL collection')
            else:
                for entry in entries:
                    path = entry.get('path') if isinstance(entry, dict) else None
                    if not isinstance(path, str) or path not in path_ranges:
                        mark_paths_incomplete(all_file_paths, 'Invalid or unexpected download URL entry')
                        continue
                    download_url = entry.get('url')
                    if not isinstance(download_url, str) or not download_url.strip():
                        mark_paths_incomplete([path], f'Missing or invalid download URL for {path}')
                        continue
                    if path in files_by_path:
                        mark_paths_incomplete([path], f'Duplicate download URL entry for {path}')
                        continue
                    files_by_path[path] = entry
                for path in all_file_paths:
                    if path not in files_by_path:
                        mark_paths_incomplete([path], f'No usable download URL returned for {path}')

        files_with_urls = list(files_by_path.values())
        results.append({'success': True, 'message': f'✅ Got download URLs for {len(files_with_urls)} file(s)'})
        
        # Step 5: Download each log file
        results.append({'success': True, 'message': f'⬇️  Downloading {len(files_with_urls)} log file(s)...'})
        
        all_logs = []
        downloaded_logs = []
        downloaded_count = 0
        failed_count = len(all_file_paths) - len(files_with_urls)
        
        for i, file_obj in enumerate(files_with_urls, 1):
            download_url = file_obj['url']
            file_path = file_obj['path']
            
            if i % 10 == 0:
                results.append({'success': True, 'message': f'  [{i}/{len(files_with_urls)}] Downloading...'})
            
            download_result = tcm_download_log_file(download_url, session_token)
            
            if download_result['success']:
                log_content = download_result['content']
                downloaded_logs.append({'path': file_path, 'content': log_content,
                                        'ranges': path_ranges[file_path]})
                all_logs.append(f"\n{'='*80}\n")
                all_logs.append(f"LOG FILE: {file_path}\n")
                all_logs.append(f"{'='*80}\n")
                all_logs.append(log_content)
                all_logs.append("\n")
                
                downloaded_count += 1
            else:
                failed_count += 1
                mark_paths_incomplete([file_path], f'Download failed for {file_path}: {download_result["error"]}')
                if failed_count <= 5:  # Only show first 5 failures
                    results.append({'success': False, 'message': f'  ❌ File {i} failed: {download_result["error"]}'})
        
        # Combine all logs
        combined_logs = ''.join(all_logs)
        results.append({'success': True, 'message': f'✅ Downloaded {downloaded_count}/{len(files_with_urls)} log file(s)'})
        
        # Step 6: Analyze the logs to extract subscription data
        results.append({'success': True, 'message': '\n📊 Analyzing subscription changes...'})
        
        # Parse all logs to extract subscription events
        subscription_events = []
        scalar_fields = (
            'eventType', 'eventId', 'eventTime', 'timestamp', 'createdAt', 'time',
            'actorUserLuid', 'scopedMetricId', 'subscriptionOperation',
            'subscriberUserLuid', 'targetUserLuid', 'metricName', 'definitionName',
            'definitionId', 'action', 'dataSourceId', 'subpage', 'embeddingWebComponent'
        )
        for downloaded_log in downloaded_logs:
            path = downloaded_log['path']
            for line_number, line in enumerate(downloaded_log['content'].split('\n'), 1):
                if not line.strip():
                    continue
                location = f'{path}, line {line_number}'
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    mark_paths_incomplete([path], f'{location}: invalid JSON')
                    continue
                if not isinstance(event, dict):
                    mark_paths_incomplete([path], f'{location}: expected JSON object')
                    continue
                invalid_fields = [name for name in scalar_fields
                                  if isinstance(event.get(name), (dict, list))]
                if invalid_fields:
                    for name in invalid_fields:
                        mark_paths_incomplete([path], f'{location}: invalid scalar field {name}')
                    continue
                if event.get('eventType') != event_type:
                    mark_paths_incomplete([path], f'{location}: missing or conflicting eventType')
                    continue
                # Normalize before fallback so false and zero remain available source values.
                for name in scalar_fields:
                    value = event.get(name)
                    event[name] = ('' if value is None else value if isinstance(value, str)
                                   else json.dumps(value))
                subscription_events.append(event)

        retrieval_complete = ranges_complete(retrieval_ranges)
        
        results.append({'success': True, 'message': f'  Found {len(subscription_events)} subscription events'})
        
        # Debug: Show sample events
        if subscription_events:
            print(f"\nDEBUG: Sample subscription event structure:")
            sample = subscription_events[0]
            print(f"  Keys: {list(sample.keys())}")
            print(f"  Full event: {json.dumps(sample, indent=2)[:500]}")
        else:
            print(f"\nDEBUG: No subscription events parsed!")
            print(f"DEBUG: Total log entries examined: {len(all_logs)}")
            if all_logs:
                print(f"DEBUG: First log entry (first 500 chars):")
                print(all_logs[0][:500])
        
        # Extract unique user LUIDs and metric IDs
        user_luids = set()
        metric_ids = set()
        
        # Store enriched events for CSV output
        enriched_events = []
        
        for event in subscription_events:
            # Extract fields from TCM activity log format
            actor_luid = event.get('actorUserLuid')
            metric_id = event.get('scopedMetricId')
            operation = event.get('subscriptionOperation', '')
            # Get event time - try common field names
            event_time = (event.get('eventTime') or event.get('timestamp') or 
                         event.get('createdAt') or event.get('time') or '')
            # Get subscriber user ID (may be different from actor in admin scenarios)
            subscriber_luid = event.get('subscriberUserLuid') or event.get('targetUserLuid') or actor_luid
            
            if actor_luid:
                user_luids.add(actor_luid)
            if subscriber_luid:
                user_luids.add(subscriber_luid)
            if metric_id:
                metric_ids.add(metric_id)
            
            # Store event for CSV output
            enriched_events.append({
                'event_time': event_time,
                'event_type': event['eventType'],
                'subscription_operation': operation,
                'subscriber_user_id': subscriber_luid,
                'subscriber_user_name': '',  # Will be filled after name lookup
                'metric_id': metric_id,
                'metric_name': event['metricName'],
                'initiating_user_id': actor_luid,
                'initiating_user_name': '',  # Will be filled after name lookup
                'event_id': event['eventId'],
                'action': event['action'],
                'definition_id': event['definitionId'],
                'definition_name': event['definitionName'],
                'datasource_id': event['dataSourceId'],
                'subpage': event['subpage'],
                'embedding_web_component': event['embeddingWebComponent']
            })
        
        results.append({'success': True, 'message': f'  Unique users: {len(user_luids)}'})
        results.append({'success': True, 'message': f'  Unique metrics: {len(metric_ids)}'})
        
        # Step 7: Authenticate with Tableau and look up names
        results.append({'success': True, 'message': '\n🔍 Authenticating with Tableau for name lookups...'})
        
        # Authenticate with PAT
        api_version = '3.19'  # Use current API version
        tableau_auth = authenticate_tableau_rest(
            tableau_server, api_version, tableau_site_id, 'pat',
            pat_name=tableau_pat_name, pat_token=tableau_pat_token
        )
        
        definition_name_map = {}
        if not tableau_auth['success']:
            results.append({'success': False, 'message': f'  ⚠️  Tableau auth failed: {tableau_auth["error"]}'})
            results.append({'success': True, 'message': '  ℹ️  Continuing with IDs only...'})
            user_name_map = {}
            metric_name_map = {}
        else:
            auth_token = tableau_auth['auth_token']
            site_id_returned = tableau_auth['site_id']
            
            results.append({'success': True, 'message': f'  ✅ Tableau authentication successful'})
            
            # Get all users to build LUID -> username map (with pagination)
            results.append({'success': True, 'message': '  📋 Fetching users...'})
            try:
                user_name_map = {}
                page_number = 1
                page_size = 1000
                
                while True:
                    users_url = f"{tableau_server}/api/{api_version}/sites/{site_id_returned}/users?pageSize={page_size}&pageNumber={page_number}"
                    users_response = requests.get(users_url, headers={'X-Tableau-Auth': auth_token}, verify=True, timeout=30)
                    
                    if users_response.status_code == 200:
                        users_data = ET.fromstring(users_response.content)
                        
                        # Get pagination info
                        pagination = users_data.find('.//{http://tableau.com/api}pagination')
                        total_available = int(pagination.get('totalAvailable', 0)) if pagination is not None else 0
                        
                        users_on_page = 0
                        for user in users_data.findall('.//t:user', {'t': 'http://tableau.com/api'}):
                            user_luid = user.get('id')
                            username = user.get('name')
                            if user_luid and username:
                                user_name_map[user_luid] = username
                                users_on_page += 1
                        
                        if page_number == 1:
                            print(f"DEBUG: Total users available: {total_available}")
                        
                        # Check if we need more pages
                        if len(user_name_map) >= total_available or users_on_page < page_size:
                            break
                        
                        page_number += 1
                    else:
                        results.append({'success': False, 'message': f'  ⚠️  Failed to fetch users: {users_response.status_code}'})
                        if page_number == 1:
                            print(f"DEBUG: Users response: {users_response.text[:500]}")
                        break
                
                results.append({'success': True, 'message': f'  ✅ Found {len(user_name_map)} users'})
                print(f"DEBUG: User map sample (first 3): {list(user_name_map.items())[:3]}")
                
                # Check specific missing users
                missing_luids = ['9c6289dd-2976-4398-b2fa-df752353975a', 'c3ea5aef-2b41-4e18-b0c4-ee309f9bf88a', 'e25e08e1-e9f5-4938-9be4-37aac23ed358']
                for luid in missing_luids:
                    if luid in user_name_map:
                        print(f"DEBUG: Found user {luid}: {user_name_map[luid]}")
                    else:
                        print(f"DEBUG: User {luid} not in site's user list (may be from different site or deleted)")
                
            except Exception as e:
                results.append({'success': False, 'message': f'  ⚠️  Error fetching users: {str(e)}'})
                user_name_map = {}
            
            # Get all metric definitions to build metric_id -> name map
            results.append({'success': True, 'message': '  📊 Fetching metric definitions...'})
            try:
                definitions_url = f"{tableau_server}/api/-/pulse/definitions?page_size=1000"
                definitions_response = requests.get(definitions_url, headers={'X-Tableau-Auth': auth_token}, verify=True, timeout=30)
                
                print(f"DEBUG: Definitions API call: {definitions_url}")
                print(f"DEBUG: Definitions response status: {definitions_response.status_code}")
                
                metric_name_map = {}
                if definitions_response.status_code == 200:
                    definitions_data = definitions_response.json()
                    print(f"DEBUG: Definitions response keys: {list(definitions_data.keys())}")
                    
                    # Try different possible keys
                    definitions = (definitions_data.get('metric_definitions', []) or 
                                 definitions_data.get('definitions', []) or
                                 definitions_data.get('data', []))
                    
                    print(f"DEBUG: Found {len(definitions)} definitions")
                    if definitions:
                        print(f"DEBUG: First definition keys: {list(definitions[0].keys())}")
                        print(f"DEBUG: First definition: {definitions[0]}")
                    else:
                        print(f"DEBUG: Full response (first 500 chars): {str(definitions_data)[:500]}")
                    
                    # Need to get all metrics for each definition
                    # For now, use definition names as metric names
                    for definition in definitions:
                        definition_id = definition.get('metadata', {}).get('id') or definition.get('id')
                        definition_name = definition.get('metadata', {}).get('name') or definition.get('name')
                        if definition_id and definition_name and definition_name != 'Unknown':
                            definition_name_map[definition_id] = definition_name
                        
                        # Get metrics for this definition
                        # Note: We're mapping metric IDs to their definition names
                        # (In reality, metrics under same definition share the name)
                        for metric_id in metric_ids:
                            # This is a simplified approach - we'd need to call get metric details
                            # for each unique metric_id to get its definition_id
                            pass
                    
                    # Alternative: Get metric details for each unique metric_id
                    print(f"DEBUG: Looking up {len(metric_ids)} metrics individually...")
                    success_count = 0
                    for i, metric_id in enumerate(metric_ids, 1):
                        try:
                            metric_url = f"{tableau_server}/api/-/pulse/metrics/{metric_id}"
                            metric_response = requests.get(metric_url, headers={'X-Tableau-Auth': auth_token}, verify=True, timeout=10)
                            
                            if i <= 3:
                                print(f"DEBUG: Metric {i} ({metric_id}): status {metric_response.status_code}")
                            
                            if metric_response.status_code == 200:
                                metric_response_data = metric_response.json()
                                
                                # Unwrap if data is nested under 'metric' key
                                if 'metric' in metric_response_data and isinstance(metric_response_data['metric'], dict):
                                    metric_data = metric_response_data['metric']
                                else:
                                    metric_data = metric_response_data
                                
                                def_id = (metric_data.get('definition_id') or 
                                         metric_data.get('metadata', {}).get('definition_id') or
                                         metric_data.get('definition', {}).get('id'))
                                
                                if i <= 3:
                                    print(f"DEBUG: Metric {i} definition_id: {def_id}")
                                    print(f"DEBUG: Metric {i} data keys: {list(metric_data.keys())}")
                                    if 'metadata' in metric_data:
                                        print(f"DEBUG: Metric {i} metadata: {metric_data['metadata']}")
                                
                                # Try to get name directly from metric data first
                                metric_name = (metric_data.get('metadata', {}).get('name') or
                                             metric_data.get('name'))
                                if metric_name == 'Unknown':
                                    metric_name = ''
                                
                                # If no direct name, find the definition name
                                if not metric_name and def_id and definitions:
                                    for definition in definitions:
                                        def_def_id = definition.get('metadata', {}).get('id') or definition.get('id')
                                        if def_def_id == def_id:
                                            metric_name = definition_name_map.get(def_id, '')
                                            break
                                    else:
                                        if i <= 3:
                                            print(f"DEBUG: Metric {i} - definition {def_id} not found in definitions list")
                                
                                if metric_name and metric_name != 'Unknown':
                                    # Check if it's a scoped metric
                                    filters = metric_data.get('specification', {}).get('filters', [])
                                    if filters:
                                        metric_name += ' (Scoped)'
                                    metric_name_map[metric_id] = metric_name
                                    success_count += 1
                                    if i <= 3:
                                        print(f"DEBUG: Metric {i} mapped to: {metric_name}")
                                else:
                                    if i <= 3:
                                        print(f"DEBUG: Metric {i} - could not extract name")
                            else:
                                results.append({'success': False, 'message': f'  ⚠️  Failed to fetch metric {metric_id}: {metric_response.status_code}'})
                                if i <= 3:
                                    print(f"DEBUG: Metric {i} fetch failed: {metric_response.text[:200]}")
                        except Exception as e:
                            results.append({'success': False, 'message': f'  ⚠️  Error fetching metric {metric_id}: {str(e)}'})
                            if i <= 3:
                                print(f"DEBUG: Metric {i} exception: {str(e)}")
                            continue
                    
                    print(f"DEBUG: Successfully mapped {success_count}/{len(metric_ids)} metrics")
                    
                    results.append({'success': True, 'message': f'  ✅ Mapped {len(metric_name_map)}/{len(metric_ids)} metrics'})
                    print(f"DEBUG: Metric map sample (first 3): {list(metric_name_map.items())[:3]}")
                    print(f"DEBUG: Sample metric IDs from logs: {list(metric_ids)[:3]}")
                else:
                    results.append({'success': False, 'message': f'  ⚠️  Failed to fetch definitions: {definitions_response.status_code}'})
                    print(f"DEBUG: Definitions response: {definitions_response.text[:500]}")
                    metric_name_map = {}
            except Exception as e:
                results.append({'success': False, 'message': f'  ⚠️  Error fetching definitions or metrics: {str(e)}'})
                metric_name_map = {}
        
        # Step 8: Enrich events with user names and metric names
        results.append({'success': True, 'message': '\n📊 Enriching subscription events...'})
        
        print(f"\nDEBUG: Enriching events...")
        print(f"DEBUG: User name map has {len(user_name_map)} entries")
        print(f"DEBUG: Metric name map has {len(metric_name_map)} entries")
        print(f"DEBUG: Total events to enrich: {len(enriched_events)}")
        
        # Enrich each event with user names and metric names
        for event in enriched_events:
            subscriber_id = event['subscriber_user_id']
            initiator_id = event['initiating_user_id']
            metric_id = event['metric_id']
            
            event['subscriber_user_name'] = user_name_map.get(subscriber_id, '')
            event['initiating_user_name'] = user_name_map.get(initiator_id, '')
            event['metric_name'] = event['metric_name'] or metric_name_map.get(metric_id, '')
            event['definition_name'] = (event['definition_name'] or
                                        definition_name_map.get(event['definition_id'], ''))
        
        results.append({'success': True, 'message': f'  ✅ Enriched {len(enriched_events)} events'})
        
        # Step 9: Create CSV file
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        date_file_label = date_label.replace(' ', '_').replace(',', '').replace('-', '_to_')
        
        results.append({'success': True, 'message': '\n📄 Creating CSV export...'})
        
        csv_filename = f"tcm_subscription_events_{date_file_label}_{site_luid}_{timestamp}.csv"
        export_directory = app.config.get('TCM_EXPORT_DIRECTORY', os.path.dirname(__file__))
        csv_path = os.path.join(export_directory, csv_filename)
        
        print(f"DEBUG: Creating CSV at: {csv_path}")
        print(f"DEBUG: Events to write: {len(enriched_events)}")
        
        try:
            with open(csv_path, 'w', newline='', encoding='utf-8') as csvfile:
                fieldnames = [
                    'Event Time',
                    'Event Type',
                    'Subscription Operation',
                    'Subscriber User ID',
                    'Subscriber User Name or email',
                    'Metric ID',
                    'Metric Name',
                    'Initiating User ID',
                    'Initiating User Name',
                    'Event ID',
                    'Action',
                    'Definition ID',
                    'Definition Name',
                    'Datasource ID',
                    'Subpage',
                    'Embedding Web Component'
                ]
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames, delimiter='\t')
                writer.writeheader()
                
                # Sort events by event time (most recent first)
                sorted_events = sorted(enriched_events, key=tcm_event_time_sort_key)
                
                for event in sorted_events:
                    writer.writerow({
                        'Event Time': event['event_time'],
                        'Event Type': event['event_type'],
                        'Subscription Operation': event['subscription_operation'],
                        'Subscriber User ID': event['subscriber_user_id'],
                        'Subscriber User Name or email': event['subscriber_user_name'],
                        'Metric ID': event['metric_id'],
                        'Metric Name': event['metric_name'],
                        'Initiating User ID': event['initiating_user_id'],
                        'Initiating User Name': event['initiating_user_name'],
                        'Event ID': event['event_id'],
                        'Action': event['action'],
                        'Definition ID': event['definition_id'],
                        'Definition Name': event['definition_name'],
                        'Datasource ID': event['datasource_id'],
                        'Subpage': event['subpage'],
                        'Embedding Web Component': event['embedding_web_component']
                    })
            
            results.append({'success': True, 'message': f'  ✅ CSV created: {csv_filename}'})
            results.append({'success': True, 'message': f'     ({len(enriched_events)} rows)'})
            results.append({'success': True, 'message': f'     📁 {csv_path}'})
            csv_files = [csv_filename]
        except Exception as e:
            results.append({'success': False, 'message': f'  ⚠️  CSV creation failed: {str(e)}'})
            print(f"ERROR creating CSV: {traceback.format_exc()}")
            csv_files = []
        
        # Step 9b: Create Hyper extract for publishing (if tableauhyperapi is available)
        hyper_files = []
        hyper_path = None
        hyper_result = None
        
        if HYPER_AVAILABLE and retrieval_complete and enriched_events:
            results.append({'success': True, 'message': '\n💎 Creating Tableau Hyper extract...'})
            
            hyper_filename = f"tcm_subscription_events_{date_file_label}_{site_luid}_{timestamp}.hyper"
            hyper_path = os.path.join(export_directory, hyper_filename)
            
            print(f"DEBUG: Creating hyper at: {hyper_path}")
            print(f"DEBUG: Events data count: {len(enriched_events)}")
            
            hyper_columns = [
                ('Event Time', 'text', 'event_time'),
                ('Event Type', 'text', 'event_type'),
                ('Subscription Operation', 'text', 'subscription_operation'),
                ('Subscriber User ID', 'text', 'subscriber_user_id'),
                ('Subscriber User Name', 'text', 'subscriber_user_name'),
                ('Metric ID', 'text', 'metric_id'),
                ('Metric Name', 'text', 'metric_name'),
                ('Initiating User ID', 'text', 'initiating_user_id'),
                ('Initiating User Name', 'text', 'initiating_user_name'),
                ('Event ID', 'text', 'event_id'),
                ('Action', 'text', 'action'),
                ('Definition ID', 'text', 'definition_id'),
                ('Definition Name', 'text', 'definition_name'),
                ('Datasource ID', 'text', 'datasource_id'),
                ('Subpage', 'text', 'subpage'),
                ('Embedding Web Component', 'text', 'embedding_web_component')
            ]
            
            try:
                hyper_result = create_hyper_extract_from_data(
                    enriched_events,
                    hyper_columns,
                    hyper_path,
                    'Subscription_Events'
                )
            except Exception as e:
                hyper_result = {'success': False, 'error': str(e)}
            
            print(f"DEBUG: Hyper result: {hyper_result}")
            
            if hyper_result['success']:
                hyper_files.append(hyper_filename)
                results.append({'success': True, 'message': f'  ✅ Hyper extract: {hyper_filename}'})
                results.append({'success': True, 'message': f'     ({hyper_result["row_count"]} rows)'})
                results.append({'success': True, 'message': f'     📁 {hyper_path}'})
            else:
                results.append({'success': False, 'message': f'  ⚠️  Hyper extract failed: {hyper_result["error"]}'})
                if 'traceback' in hyper_result:
                    print(f"ERROR creating hyper: {hyper_result['traceback']}")
        
        # Step 10: Publish datasources if requested
        published_datasources = []
        
        if publish_datasources and (not retrieval_complete or not enriched_events):
            publication_message = 'Publication blocked: retrieval must be complete and contain rows'
            results.append({'success': False, 'message': publication_message})
        elif publish_datasources and not tableau_auth['success']:
            publication_message = 'Publication blocked: Tableau credentials unavailable'
            results.append({'success': False, 'message': publication_message})
        elif publish_datasources and hyper_files and hyper_result and hyper_result.get('success'):
            publication_status = 'failed'
            results.append({'success': True, 'message': '\n📤 Publishing datasource to Tableau Cloud...'})
            
            project_name = data.get('project_name', 'Default').strip()
            datasource_prefix = data.get('datasource_prefix', 'TCM Activity').strip()
            
            # We already have auth from earlier steps
            # auth_token, site_id_returned are from Tableau auth
            
            # Publish Subscription Events datasource
            ds_name = f"{datasource_prefix} - Subscription Events"
            results.append({'success': True, 'message': f'  📊 Publishing: {ds_name}'})
            
            try:
                publish_result = publish_hyper_file(
                    tableau_server,
                    site_id_returned,
                    auth_token,
                    project_name,
                    ds_name,
                    hyper_path,
                    api_version
                )
            except Exception as e:
                publish_result = {'success': False, 'error': str(e)}
            
            if publish_result['success']:
                publication_status = 'succeeded'
                publication_message = 'Publication succeeded'
                published_datasources.append({
                    'name': ds_name,
                    'id': publish_result['datasource_id'],
                    'url': publish_result.get('web_url')
                })
                results.append({'success': True, 'message': f'     ✅ Published successfully'})
                if publish_result.get('web_url'):
                    results.append({'success': True, 'message': f'     🔗 {publish_result["web_url"]}'})
            else:
                # The helper may return a caught transport timeout after the server accepted replacement.
                publication_message = f'Publication failed: {publish_result["error"]}. Remote outcome is unknown; verify before retrying.'
                results.append({'success': False, 'message': f'     ❌ Failed: {publish_result["error"]}'})
        elif publish_datasources and not HYPER_AVAILABLE:
            publication_message = 'Publication blocked: tableauhyperapi not installed'
            results.append({'success': False, 'message': '\n⚠️  Cannot publish: tableauhyperapi not installed'})
            results.append({'success': True, 'message': '   Run: pip install tableauhyperapi'})
        elif publish_datasources and hyper_result and not hyper_result.get('success'):
            publication_status = 'failed'
            publication_message = f'Publication failed: extraction failed: {hyper_result["error"]}'
        
        # Step 11: Save combined logs to text file (optional, for debugging)
        output_filename = f"tcm_metric_subscription_logs_{date_file_label}_{site_luid}_{timestamp}.txt"
        output_path = os.path.join(export_directory, output_filename)
        
        try:
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(f"TABLEAU CLOUD MANAGER - METRIC SUBSCRIPTION CHANGE LOGS\n")
                f.write(f"Site LUID: {site_luid}\n")
                f.write(f"Date Range: {date_label}\n")
                f.write(f"Event type: {event_type}\n")
                f.write(f"Total Files Downloaded: {downloaded_count}\n")
                f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write("="*80 + "\n\n")
                f.write(combined_logs)
            
            results.append({'success': True, 'message': f'💾 Saved to file: {output_filename}'})
            results.append({'success': True, 'message': f'📁 Full path: {output_path}'})
            print(f"\n✅ Metric subscription logs saved to: {output_path}\n")
        except Exception as e:
            results.append({'success': False, 'message': f'⚠️  Failed to save file: {str(e)}'})
            print(f"ERROR saving file: {str(e)}")
        
        # Summary
        results.append({'success': True, 'message': '\n📊 SUMMARY'})
        results.append({'success': True, 'message': '=' * 60})
        results.append({'success': True, 'message': f'✅ Successfully downloaded: {downloaded_count} file(s)'})
        if failed_count > 0:
            results.append({'success': True, 'message': f'❌ Failed: {failed_count} file(s)'})
        results.append({'success': True, 'message': f'📊 Total log size: {len(combined_logs):,} characters'})
        results.append({'success': True, 'message': f'📅 Date range: {date_label}'})
        results.append({'success': True, 'message': f'🔍 Event type: {event_type}'})
        results.append({'success': True, 'message': f'📊 Output Files:'})
        results.append({'success': True, 'message': f'   • Raw logs: {output_filename}'})
        if csv_files:
            results.append({'success': True, 'message': f'   • CSV export: {csv_files[0]}'})
        if hyper_files:
            results.append({'success': True, 'message': f'   • Hyper extract: {hyper_files[0]}'})
        if published_datasources:
            results.append({'success': True, 'message': f'   • Published datasources: {len(published_datasources)}'})
            for ds in published_datasources:
                results.append({'success': True, 'message': f'     - {ds["name"]}'})
        results.append({'success': True, 'message': f'   • {len(user_luids)} unique users'})
        results.append({'success': True, 'message': f'   • {len(metric_ids)} unique metrics'})
        results.append({'success': True, 'message': f'   • {len(enriched_events)} subscription events'})
        
        summary = f"Downloaded {downloaded_count} logs, analyzed {len(subscription_events)} events"
        if failed_count > 0:
            summary += f", {failed_count} failed"
        if not retrieval_complete:
            summary = f'Incomplete retrieval: {summary}'
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'log_count': downloaded_count,
            'failed_count': failed_count,
            'output_file': output_filename,
            'csv_file': csv_files[0] if csv_files else None,
            'hyper_file': hyper_files[0] if hyper_files else None,
            'published_datasources': published_datasources,
            'events_analyzed': len(subscription_events),
            'unique_users': len(user_luids),
            'unique_metrics': len(metric_ids),
            'events_data': enriched_events,
            'retrieval_complete': retrieval_complete,
            'retrieval_status': 'complete' if retrieval_complete else 'incomplete',
            'retrieval_ranges': retrieval_ranges,
            'publication_status': publication_status,
            'publication_message': publication_message
        })
        
    except Exception as e:
        # Get full stack trace
        tb_str = traceback.format_exc()
        print(f"ERROR in tcm_activity_logs: {tb_str}")
        
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}',
            'traceback': tb_str,
            'error_type': type(e).__name__
        })

@app.route('/remove-all-followers', methods=['POST'])
def remove_all_followers():
    """Remove all followers from all non-default (scoped) metrics for a given definition ID"""
    try:
        data = request.get_json()
        results = []
        
        # Extract form data
        server_host = data.get('server_host', '').strip().rstrip('/')
        site_content_url = data.get('site_content_url', '').strip()
        auth_method = data.get('auth_method')
        definition_id = data.get('definition_id', '').strip()
        
        # Validate required fields
        if not all([server_host, site_content_url is not None, auth_method, definition_id]):
            return jsonify({
                'success': False,
                'error': 'All fields are required (server host, site content URL, auth method, and definition ID)'
            })
        
        results.append({'success': True, 'message': '🚀 Starting remove-all-followers...'})
        
        # Sign in to server
        try:
            if auth_method == 'password':
                username = data.get('username', '').strip()
                password = data.get('password', '').strip()
                if not username or not password:
                    return jsonify({'success': False, 'error': 'Username and password are required'})
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "password",
                                                     username=username, password=password)
            elif auth_method == 'pat':
                pat_name = data.get('pat_name', '').strip()
                pat_token = data.get('pat_token', '').strip()
                if not pat_name or not pat_token:
                    return jsonify({'success': False, 'error': 'PAT name and token are required'})
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "pat",
                                                     pat_name=pat_name, pat_token=pat_token)
            else:
                return jsonify({'success': False, 'error': 'Invalid authentication method'})
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'})
        
        results.append({'success': True, 'message': '✅ Signed in successfully'})
        
        # Get the definition details to get its name
        try:
            definition = get_pulse_definition(server_host, definition_id, rest_token)
            definition_name = definition.get('metadata', {}).get('name', 'Unknown Definition')
            results.append({'success': True, 'message': f'📊 Found definition: {definition_name}'})
        except Exception as e:
            force_sign_out(server_host, rest_token)
            return jsonify({'success': False, 'error': f'Failed to get definition: {str(e)}'})
        
        # Get all metrics for this definition (include metrics without followers)
        try:
            metrics_result = get_all_metrics_for_definition_rest(server_host, rest_token, definition_id, exclude_metrics_without_followers=False)
            if not metrics_result['success']:
                force_sign_out(server_host, rest_token)
                return jsonify({'success': False, 'error': f'Failed to get metrics: {metrics_result.get("error")}'})
            all_metrics = metrics_result.get('metrics', [])
            results.append({'success': True, 'message': f'📈 Found {len(all_metrics)} metrics in this definition'})
        except Exception as e:
            force_sign_out(server_host, rest_token)
            return jsonify({'success': False, 'error': f'Failed to get metrics: {str(e)}'})
        
        # Process only non-default (scoped) metrics: remove all followers from each
        metrics_processed = 0
        total_followers_removed = 0
        failed_count = 0
        
        for i, metric in enumerate(all_metrics, 1):
            metric_id = metric.get('id') or metric.get('metadata', {}).get('id')
            is_default = metric.get('is_default', False)
            
            if is_default:
                results.append({'success': True, 'message': f'⏭️ Skipping default metric {metric_id}'})
                continue
            
            try:
                follower_ids = get_metric_followers(server_host, rest_token, metric_id)
                if not follower_ids:
                    results.append({'success': True, 'message': f'ℹ️ Metric {metric_id} has no followers'})
                    continue
                
                result = remove_followers(server_host, rest_token, metric_id, follower_ids)
                results.append(result)
                if result.get('success'):
                    metrics_processed += 1
                    # Parse "Removed N followers" from message if needed; else count from len(follower_ids)
                    total_followers_removed += len(follower_ids)
                else:
                    failed_count += 1
            except Exception as e:
                results.append({'success': False, 'message': f'❌ Failed to process metric {metric_id}: {str(e)}'})
                failed_count += 1
        
        force_sign_out(server_host, rest_token)
        
        summary = f"Removed all followers from {metrics_processed} non-default metric(s) ({total_followers_removed} total followers removed)"
        if failed_count > 0:
            summary += f"; {failed_count} metric(s) failed"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'definition_name': definition_name,
            'definition_id': definition_id,
            'metrics_processed': metrics_processed,
            'total_followers_removed': total_followers_removed,
            'failed_count': failed_count
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}'
        })


@app.route('/zero-follower-metrics', methods=['POST'])
def zero_follower_metrics():
    """Find metrics within a definition that have zero followers"""
    try:
        data = request.get_json()
        results = []
        
        # Extract form data
        server_host = data.get('server_host', '').strip().rstrip('/')
        site_content_url = data.get('site_content_url', '').strip()
        auth_method = data.get('auth_method')
        definition_id = data.get('definition_id', '').strip()
        delete_metrics = data.get('delete_metrics', False)  # Checkbox value
        include_follower_counts = data.get('include_follower_counts', True)  # Checkbox value, default True for backward compatibility
        
        # Validate required fields
        if not all([server_host, site_content_url is not None, auth_method, definition_id]):
            return jsonify({
                'success': False,
                'error': 'All fields are required (server host, site content URL, auth method, and definition ID)'
            })
        
        results.append({'success': True, 'message': '🚀 Starting zero follower metric analysis...'})
        
        # Sign in to server
        try:
            if auth_method == 'password':
                username = data.get('username', '').strip()
                password = data.get('password', '').strip()
                if not username or not password:
                    return jsonify({'success': False, 'error': 'Username and password are required'})
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "password", 
                                                     username=username, password=password)
            elif auth_method == 'pat':
                pat_name = data.get('pat_name', '').strip()
                pat_token = data.get('pat_token', '').strip()
                if not pat_name or not pat_token:
                    return jsonify({'success': False, 'error': 'PAT name and token are required'})
                rest_token, site_id = sign_in_rest_xml(server_host, site_content_url, "pat", 
                                                     pat_name=pat_name, pat_token=pat_token)
            else:
                return jsonify({'success': False, 'error': 'Invalid authentication method'})
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'})
        
        results.append({'success': True, 'message': '✅ Signed in successfully'})
        
        # Get the definition details to get its name
        try:
            definition = get_pulse_definition(server_host, definition_id, rest_token)
            definition_name = definition.get('metadata', {}).get('name', 'Unknown Definition')
            results.append({'success': True, 'message': f'📊 Found definition: {definition_name}'})
        except Exception as e:
            force_sign_out(server_host, rest_token)
            return jsonify({'success': False, 'error': f'Failed to get definition: {str(e)}'})
        
        # Get all metrics for this definition (include metrics without followers)
        try:
            metrics_result = get_all_metrics_for_definition_rest(server_host, rest_token, definition_id, exclude_metrics_without_followers=False)
            
            if not metrics_result['success']:
                force_sign_out(server_host, rest_token)
                return jsonify({'success': False, 'error': f'Failed to get metrics: {metrics_result.get("error")}'})
            
            all_metrics = metrics_result.get('metrics', [])
            results.append({'success': True, 'message': f'📈 Found {len(all_metrics)} metrics in this definition'})
        except Exception as e:
            force_sign_out(server_host, rest_token)
            return jsonify({'success': False, 'error': f'Failed to get metrics: {str(e)}'})
        
        # Get follower information (conditional based on include_follower_counts option)
        metric_follower_counts = {}
        metrics_with_followers_set = set()
        use_metric_is_followed = False
        
        # Check if metrics have is_followed field (check first metric only)
        if all_metrics:
            sample_metric = all_metrics[0]
            if 'is_followed' in sample_metric:
                use_metric_is_followed = True
                print(f"[Follower Analysis] Metrics have 'is_followed' field - can use directly!")
        
        if include_follower_counts:
            # Full approach: Fetch all subscriptions and build count map (needed for counts)
            print(f"[Follower Analysis] Fetching all subscriptions to build follower counts...")
            results.append({'success': True, 'message': '👥 Fetching subscription data (with counts)...'})
            
            try:
                subscriptions_result = get_all_subscriptions_rest(server_host, rest_token)
                if subscriptions_result['success']:
                    all_subscriptions = subscriptions_result.get('subscriptions', [])
                    print(f"[Follower Analysis] Retrieved {len(all_subscriptions)} total subscriptions")
                    
                    # Build a map of metric_id -> follower count
                    for sub in all_subscriptions:
                        m_id = sub.get('metric_id')
                        if m_id:
                            metric_follower_counts[m_id] = metric_follower_counts.get(m_id, 0) + 1
                            metrics_with_followers_set.add(m_id)
                    
                    print(f"[Follower Analysis] Built follower count map for {len(metric_follower_counts)} metrics with followers")
                else:
                    print(f"[Follower Analysis] WARNING: Could not fetch subscriptions: {subscriptions_result.get('error')}")
                    metric_follower_counts = {}
            except Exception as e:
                print(f"[Follower Analysis] WARNING: Exception fetching subscriptions: {str(e)}")
                metric_follower_counts = {}
        elif use_metric_is_followed:
            # Fastest approach: Use is_followed field directly from metrics - NO subscription fetch needed!
            print(f"[Follower Analysis] Using 'is_followed' field from metrics - skipping subscription fetch (fastest mode)")
            results.append({'success': True, 'message': '⚡ Using is_followed field from metrics (no subscription fetch needed - fastest!)'})
        else:
            # Fallback: Fetch subscriptions to build a set of metric_ids with followers (boolean check only)
            # Only needed if metrics don't have is_followed field
            print(f"[Follower Analysis] Metrics don't have 'is_followed' field - fetching subscriptions for boolean check...")
            results.append({'success': True, 'message': '👥 Fetching subscription data (boolean check only - faster)...'})
            
            try:
                subscriptions_result = get_all_subscriptions_rest(server_host, rest_token)
                if subscriptions_result['success']:
                    all_subscriptions = subscriptions_result.get('subscriptions', [])
                    print(f"[Follower Analysis] Retrieved {len(all_subscriptions)} total subscriptions")
                    
                    # Build a set of metric_ids that have followers (boolean check only, no counting)
                    for sub in all_subscriptions:
                        m_id = sub.get('metric_id')
                        if m_id:
                            metrics_with_followers_set.add(m_id)
                    
                    print(f"[Follower Analysis] Built set of {len(metrics_with_followers_set)} metrics with followers (no counts)")
                else:
                    print(f"[Follower Analysis] WARNING: Could not fetch subscriptions: {subscriptions_result.get('error')}")
            except Exception as e:
                print(f"[Follower Analysis] WARNING: Exception fetching subscriptions: {str(e)}")
        
        # Check each metric for followers
        print(f"[Follower Analysis] Analyzing {len(all_metrics)} metrics...")
        zero_follower_metrics = []
        metrics_with_followers = []
        
        for i, metric in enumerate(all_metrics, 1):
            if i % 100 == 0 or i == len(all_metrics):
                print(f"[Follower Analysis] Processing metric {i}/{len(all_metrics)}...")
            
            metric_id = metric.get('id')
            is_default = metric.get('is_default', False)
            
            # Build metric name - simplified to just show definition name and type
            metric_name = definition_name
            if is_default:
                metric_name += " (Default)"
            else:
                metric_name += " (Scoped)"
            
            # Check if metric has followers (boolean check, not count)
            has_followers = False
            
            # Priority 1: Use is_followed field from metric object (fastest - no API calls needed)
            if use_metric_is_followed and 'is_followed' in metric:
                has_followers = metric.get('is_followed', False)
            # Priority 2: Use subscription map/set (if we fetched subscriptions)
            elif include_follower_counts:
                # Use count map if we built it
                has_followers = metric_id in metric_follower_counts
            elif metrics_with_followers_set:
                # Use set if we built it (boolean check only)
                has_followers = metric_id in metrics_with_followers_set
            else:
                # Fallback: if somehow we have neither, default to False (zero followers)
                has_followers = False
            
            if not has_followers:
                zero_follower_metrics.append({
                    'id': metric_id,
                    'name': metric_name,
                    'is_default': is_default,
                    'follower_count': 0
                })
            else:
                # Get actual count for display purposes (if include_follower_counts is enabled)
                if include_follower_counts:
                    follower_count = metric_follower_counts.get(metric_id, 1)
                else:
                    # If counts not requested, just use 1 as placeholder (we know it has followers)
                    follower_count = 1
                
                metrics_with_followers.append({
                    'id': metric_id,
                    'name': metric_name,
                    'is_default': is_default,
                    'follower_count': follower_count
                })
        
        print(f"[Follower Analysis] COMPLETE: {len(zero_follower_metrics)} metrics with zero followers, {len(metrics_with_followers)} metrics with followers")
        
        # Delete zero follower metrics if requested
        deleted_count = 0
        failed_deletions = 0
        skipped_default = 0
        
        if delete_metrics and zero_follower_metrics:
            print(f"[Deletion] Starting deletion of {len(zero_follower_metrics)} zero follower metrics...")
            results.append({'success': True, 'message': f'🗑️ Starting deletion of {len(zero_follower_metrics)} zero follower metrics...'})
            
            for i, metric in enumerate(zero_follower_metrics, 1):
                metric_id = metric['id']
                is_default = metric['is_default']
                
                # Skip default metrics - they cannot be deleted
                if is_default:
                    skipped_default += 1
                    if i % 50 == 0 or i == len(zero_follower_metrics):
                        print(f"[Deletion] Processing {i}/{len(zero_follower_metrics)}... (skipped {skipped_default} default metrics)")
                    continue
                
                if i % 50 == 0 or i == len(zero_follower_metrics):
                    print(f"[Deletion] Deleting metric {i}/{len(zero_follower_metrics)}... (deleted: {deleted_count}, failed: {failed_deletions})")
                
                try:
                    delete_result = delete_metric_rest(server_host, rest_token, metric_id)
                    if delete_result['success']:
                        deleted_count += 1
                    else:
                        failed_deletions += 1
                        error_msg = delete_result.get('error', 'Unknown error')
                        results.append({'success': False, 'message': f'❌ Failed to delete metric {metric_id}: {error_msg}'})
                except Exception as e:
                    failed_deletions += 1
                    print(f"[Deletion] Exception deleting metric {metric_id}: {str(e)}")
                    results.append({'success': False, 'message': f'❌ Exception deleting metric {metric_id}: {str(e)}'})
            
            print(f"[Deletion] COMPLETE: Deleted {deleted_count} metrics, {failed_deletions} failed, {skipped_default} skipped (default metrics)")
            results.append({'success': True, 'message': f'✅ Deletion complete: {deleted_count} deleted, {failed_deletions} failed, {skipped_default} skipped (default)'})
        
        # Sign out
        force_sign_out(server_host, rest_token)
        
        # Build summary
        total_metrics = len(all_metrics)
        zero_count = len(zero_follower_metrics)
        with_followers_count = len(metrics_with_followers)
        
        results.append({'success': True, 'message': f'✅ Analysis complete!'})
        results.append({'success': True, 'message': f'📊 Total metrics: {total_metrics}'})
        results.append({'success': True, 'message': f'🚫 Metrics with zero followers: {zero_count}'})
        results.append({'success': True, 'message': f'👥 Metrics with followers: {with_followers_count}'})
        
        # Add details for zero follower metrics (just IDs in a list)
        if zero_follower_metrics:
            results.append({'success': True, 'message': '---'})
            results.append({'success': True, 'message': f'🔍 Zero Follower Metrics ({zero_count}):'})
            metric_ids_list = [m['id'] for m in zero_follower_metrics]
            results.append({'success': True, 'message': f'  IDs: {", ".join(metric_ids_list)}'})
        
        summary = f"Found {zero_count} metric(s) with zero followers out of {total_metrics} total metrics"
        if delete_metrics:
            summary += f" | Deleted: {deleted_count}, Failed: {failed_deletions}, Skipped (default): {skipped_default}"
        
        return jsonify({
            'success': True,
            'results': results,
            'summary': summary,
            'definition_name': definition_name,
            'definition_id': definition_id,
            'total_metrics': total_metrics,
            'zero_follower_count': zero_count,
            'zero_follower_metrics': zero_follower_metrics,
            'metrics_with_followers': metrics_with_followers,
            'include_follower_counts': include_follower_counts,  # Flag to indicate if counts were included
            'deleted_count': deleted_count if delete_metrics else 0,
            'failed_deletions': failed_deletions if delete_metrics else 0,
            'skipped_default': skipped_default if delete_metrics else 0
        })
        
    except Exception as e:
        tb_str = traceback.format_exc()
        print(f"ERROR in zero_follower_metrics: {tb_str}")
        
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}',
            'traceback': tb_str
        })


# ------------------------------
# Favorite Metrics
# ------------------------------

@app.route('/favorite-metrics', methods=['POST'])
def favorite_metrics():
    """Get metrics marked as favorites by the authenticated user"""
    try:
        data = request.get_json()
        results = []

        server_host = data.get('server_host', '').strip().rstrip('/')
        site_content_url = data.get('site_content_url', '').strip()
        auth_method = data.get('auth_method')

        if not all([server_host, auth_method]):
            return jsonify({'success': False, 'error': 'Server host and authentication method are required'})

        results.append({'success': True, 'message': '🚀 Starting favorite metrics lookup...'})

        # Sign in using authenticate_tableau_rest which also returns user_id
        try:
            if auth_method == 'password':
                username = data.get('username', '').strip()
                password = data.get('password', '').strip()
                if not username or not password:
                    return jsonify({'success': False, 'error': 'Username and password are required'})
                auth_result = authenticate_tableau_rest(
                    server_host, API_VERSION, site_content_url,
                    'password', username=username, password=password
                )
            elif auth_method == 'pat':
                pat_name = data.get('pat_name', '').strip()
                pat_token = data.get('pat_token', '').strip()
                if not pat_name or not pat_token:
                    return jsonify({'success': False, 'error': 'PAT name and token are required'})
                auth_result = authenticate_tableau_rest(
                    server_host, API_VERSION, site_content_url,
                    'pat', pat_name=pat_name, pat_token=pat_token
                )
            else:
                return jsonify({'success': False, 'error': 'Invalid authentication method'})

            if not auth_result['success']:
                return jsonify({'success': False, 'error': f"Authentication failed: {auth_result.get('error')}"})

            auth_token = auth_result['auth_token']
            user_id = auth_result['user_id']
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'})

        results.append({'success': True, 'message': f'✅ Signed in successfully'})

        # Fetch the current user's followed metrics using the same endpoint the Tableau UI uses
        results.append({'success': True, 'message': '📋 Fetching followed metrics...'})

        headers = {'X-Tableau-Auth': auth_token, 'Accept': 'application/json'}

        try:
            url = f"{server_host}/api/-/pulse/metrics:followedMetricsGroups?group_by=GROUP_BY_DATASOURCE_LABEL&sort_order=SORT_ORDER_ASCENDING"
            response = requests.get(url, headers=headers, verify=True, timeout=REQUEST_TIMEOUT)

            if response.status_code != 200:
                force_sign_out(server_host, auth_token)
                return jsonify({'success': False, 'error': f"Failed to get followed metrics. Status: {response.status_code}, Response: {response.text}"})

            response_data = response.json()
            print(f"[Favorite Metrics] followedMetricsGroups response keys: {list(response_data.keys())}")
        except Exception as e:
            force_sign_out(server_host, auth_token)
            return jsonify({'success': False, 'error': f'Failed to get followed metrics: {str(e)}'})

        # Extract all metrics from the grouped response
        all_followed_metrics = []
        groups = (
            response_data.get('metric_groups') or
            response_data.get('groups') or
            response_data.get('metricGroups') or
            []
        )

        print(f"[Favorite Metrics] Number of groups: {len(groups)}")

        for group in groups:
            group_label = group.get('group_metadata', {}).get('group_label', '')
            metrics_in_group = group.get('metrics') or group.get('metric') or []
            for metric in metrics_in_group:
                metric['_group_label'] = group_label  # carry group label forward
            all_followed_metrics.extend(metrics_in_group)

        results.append({'success': True, 'message': f'📋 Found {len(all_followed_metrics)} followed metric(s) across {len(groups)} group(s)'})

        # Filter for favorites: tags is an array of objects; check tag.value == 'favorite'
        favorites = [
            m for m in all_followed_metrics
            if any(t.get('value') == 'favorite' for t in m.get('tags', []))
        ]
        results.append({'success': True, 'message': f'⭐ Found {len(favorites)} favorite metric(s)'})

        if not favorites:
            force_sign_out(server_host, auth_token)
            return jsonify({
                'success': True,
                'results': results,
                'summary': 'No favorite metrics found for this user',
                'favorite_metrics': [],
                'total_favorites': 0
            })

        # Enrich each favorite with definition details (definition name via cache)
        results.append({'success': True, 'message': '📊 Fetching definition details...'})

        definition_cache = {}
        favorite_metrics_list = []

        for metric in favorites:
            metric_id = metric.get('id') or metric.get('metric_id', '')
            definition_id = metric.get('definition_id', '')
            is_default = metric.get('is_default', False)

            # Look up definition name (cached)
            if definition_id and definition_id not in definition_cache:
                try:
                    def_response = requests.get(
                        f"{server_host}/api/-/pulse/definitions/{definition_id}",
                        headers=headers, verify=True, timeout=REQUEST_TIMEOUT
                    )
                    if def_response.status_code == 200:
                        def_data = def_response.json().get('definition', {})
                        definition_cache[definition_id] = def_data.get('metadata', {}).get('name', 'Unknown Definition')
                    else:
                        definition_cache[definition_id] = 'Unknown Definition'
                except Exception:
                    definition_cache[definition_id] = 'Unknown Definition'

            definition_name = definition_cache.get(definition_id, '')

            # Build a human-readable filter string for scoped metrics
            filters_str = ''
            if not is_default:
                filters = metric.get('specification', {}).get('filters', [])
                if filters:
                    filter_parts = []
                    for f in filters:
                        field = f.get('field', '')
                        values = f.get('values', [])
                        if field and values:
                            filter_parts.append(f"{field}: {', '.join(str(v) for v in values)}")
                    filters_str = ' | '.join(filter_parts)

            favorite_metrics_list.append({
                'metric_id': metric_id,
                'definition_id': definition_id,
                'definition_name': definition_name,
                'datasource_label': metric.get('_group_label', ''),
                'metric_type': 'Default' if is_default else 'Scoped',
                'filters': filters_str,
            })

        force_sign_out(server_host, auth_token)

        results.append({'success': True, 'message': f'✅ Retrieved details for {len(favorite_metrics_list)} favorite metric(s)'})

        return jsonify({
            'success': True,
            'results': results,
            'summary': f"Found {len(favorite_metrics_list)} favorite metric(s) for the authenticated user",
            'favorite_metrics': favorite_metrics_list,
            'total_favorites': len(favorite_metrics_list)
        })

    except Exception as e:
        tb_str = traceback.format_exc()
        print(f"ERROR in favorite_metrics: {tb_str}")
        return jsonify({
            'success': False,
            'error': f'Unexpected error: {str(e)}',
            'traceback': tb_str
        })


@app.route('/backup', methods=['POST'])
def backup_pulse():
    """Create a backup ZIP of a datasource and all its Pulse definitions"""
    try:
        data = request.get_json()
        results = []

        server_url = data.get('server_url', '').strip().rstrip('/')
        site_content_url = data.get('site_content_url', '').strip()
        datasource_name = data.get('datasource_name', '').strip()
        auth_method = data.get('auth_method', '').strip()
        username = data.get('username', '').strip()
        password = data.get('password', '').strip()
        pat_name = data.get('pat_name', '').strip()
        pat_token = data.get('pat_token', '').strip()

        # If datasource field contains a full URL, extract server/site from it
        parsed_ds_url = parse_tableau_datasource_url(datasource_name)
        if parsed_ds_url:
            if not server_url:
                server_url = parsed_ds_url['server_url']
            if not site_content_url:
                site_content_url = parsed_ds_url['site_content_url']
            results.append({'success': True, 'message': f'🔗 Parsed datasource URL — server: {server_url}, site: {site_content_url or "(default)"}'})

        if not all([server_url, datasource_name, auth_method]):
            return jsonify({'success': False, 'error': 'server_url, datasource_name, and auth_method are required'})

        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating...'})
        try:
            if auth_method == 'pat':
                token, site_id, _ = sign_in_rest(server_url, site_content_url, pat_name=pat_name, pat_secret=pat_token)
            else:
                token, site_id, _ = sign_in_rest(server_url, site_content_url, username=username, password=password)
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}'})
        results.append({'success': True, 'message': '✅ Authenticated'})

        # Get datasource details
        results.append({'success': True, 'message': f'🔍 Looking up datasource...'})
        try:
            ds = get_datasource_details_by_name(server_url, token, site_id, datasource_name)
        except Exception as e:
            force_sign_out(server_url, token)
            return jsonify({'success': False, 'error': str(e), 'results': results})
        ds_id = ds['id']
        ds_project = ds.get('project', {}).get('name', 'Default')
        datasource_name = ds['name']  # use the actual name from Tableau, not the user's input
        results.append({'success': True, 'message': f'✅ Found datasource "{datasource_name}" in project: {ds_project}'})

        # Download datasource file
        results.append({'success': True, 'message': '⬇️ Downloading datasource file...'})
        try:
            tdsx_data = download_datasource_tdsx(server_url, token, site_id, ds_id)
        except Exception as e:
            force_sign_out(server_url, token)
            return jsonify({'success': False, 'error': f'Datasource download failed: {str(e)}', 'results': results})
        results.append({'success': True, 'message': f'✅ Downloaded datasource ({len(tdsx_data):,} bytes)'})

        # Fetch all Pulse definitions for this datasource
        results.append({'success': True, 'message': '📋 Fetching Pulse definitions...'})
        definition_ids = get_definitions_to_copy(server_url, token, ds_id, 'all')
        definitions = []
        for def_id in definition_ids:
            try:
                defn = get_pulse_definition(server_url, def_id, token)
                definitions.append(defn)
            except Exception as e:
                results.append({'success': False, 'message': f'  ⚠️ Could not fetch definition {def_id}: {str(e)}'})
        results.append({'success': True, 'message': f'✅ Fetched {len(definitions)} definition(s)'})

        # Package into ZIP
        results.append({'success': True, 'message': '📦 Creating backup package...'})
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zf:
            metadata = {
                'source_server': server_url,
                'source_site': site_content_url,
                'datasource_name': datasource_name,
                'datasource_id': ds_id,
                'project': ds_project,
                'definition_count': len(definitions),
                'created_at': timestamp
            }
            zf.writestr('metadata.json', json.dumps(metadata, indent=2))
            zf.writestr('definitions.json', json.dumps(definitions, indent=2))
            zf.writestr(f'{datasource_name}.tdsx', tdsx_data)
        zip_buffer.seek(0)
        zip_b64 = base64.b64encode(zip_buffer.read()).decode('utf-8')
        zip_filename = f'pulse_backup_{datasource_name}_{timestamp}.zip'

        force_sign_out(server_url, token)
        results.append({'success': True, 'message': '✅ Backup complete!'})

        return jsonify({
            'success': True,
            'results': results,
            'zip_b64': zip_b64,
            'zip_filename': zip_filename,
            'summary': f'Backed up {len(definitions)} definition(s) and datasource "{datasource_name}" (project: {ds_project})',
            'project': ds_project,
            'definition_count': len(definitions)
        })

    except Exception as e:
        tb_str = traceback.format_exc()
        return jsonify({'success': False, 'error': str(e), 'traceback': tb_str})


@app.route('/restore', methods=['POST'])
def restore_pulse():
    """Restore a Pulse backup ZIP to a Tableau site"""
    try:
        results = []

        server_url = request.form.get('server_url', '').strip().rstrip('/')
        site_content_url = request.form.get('site_content_url', '').strip()
        auth_method = request.form.get('auth_method', '').strip()
        target_project = request.form.get('target_project', '').strip()
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '').strip()
        pat_name = request.form.get('pat_name', '').strip()
        pat_token = request.form.get('pat_token', '').strip()

        if 'backup_file' not in request.files:
            return jsonify({'success': False, 'error': 'No backup file uploaded'})
        if not all([server_url, auth_method]):
            return jsonify({'success': False, 'error': 'server_url and auth_method are required'})

        # Read and parse ZIP
        zip_data = request.files['backup_file'].read()
        try:
            with zipfile.ZipFile(io.BytesIO(zip_data), 'r') as zf:
                metadata = json.loads(zf.read('metadata.json'))
                definitions = json.loads(zf.read('definitions.json'))
                ds_filename = f"{metadata['datasource_name']}.tdsx"
                tdsx_data = zf.read(ds_filename)
        except Exception as e:
            return jsonify({'success': False, 'error': f'Failed to read backup file: {str(e)}'})

        original_project = metadata.get('project', 'Default')
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        restore_project = target_project if target_project else f"Restored_{timestamp}"
        datasource_name = metadata['datasource_name']
        definition_count = len(definitions)

        results.append({'success': True, 'message': f'📦 Loaded backup: {definition_count} definition(s), datasource "{datasource_name}"'})
        results.append({'success': True, 'message': f'📁 Original project: {original_project}'})
        results.append({'success': True, 'message': f'📁 Restoring to project: {restore_project}'})

        # Authenticate
        results.append({'success': True, 'message': '🔐 Authenticating...'})
        try:
            if auth_method == 'pat':
                token, site_id, _ = sign_in_rest(server_url, site_content_url, pat_name=pat_name, pat_secret=pat_token)
            else:
                token, site_id, _ = sign_in_rest(server_url, site_content_url, username=username, password=password)
        except Exception as e:
            return jsonify({'success': False, 'error': f'Authentication failed: {str(e)}', 'results': results})
        results.append({'success': True, 'message': '✅ Authenticated'})

        # Resolve or create project
        results.append({'success': True, 'message': f'🔍 Resolving project "{restore_project}"...'})
        try:
            project_id, was_created = get_or_create_project(server_url, site_id, token, restore_project)
        except Exception as e:
            force_sign_out(server_url, token)
            return jsonify({'success': False, 'error': str(e), 'results': results})
        if was_created:
            results.append({'success': True, 'message': f'✅ Created new project: {restore_project}'})
        else:
            results.append({'success': True, 'message': f'✅ Found project: {restore_project}'})

        # Publish datasource
        results.append({'success': True, 'message': f'⬆️ Publishing datasource "{datasource_name}"...'})
        pub_result = publish_datasource_file(server_url, site_id, token, project_id, datasource_name, tdsx_data, ds_filename)
        if not pub_result['success']:
            force_sign_out(server_url, token)
            return jsonify({'success': False, 'error': f"Datasource publish failed: {pub_result['error']}", 'results': results})
        new_ds_id = pub_result['datasource_id']
        ds_web_url = pub_result.get('web_url')
        results.append({'success': True, 'message': f'✅ Datasource published'})

        # Recreate definitions — non-correlated first so ID remapping works in one pass
        results.append({'success': True, 'message': f'📋 Recreating {definition_count} definition(s)...'})
        sorted_defs = sorted(
            definitions,
            key=lambda d: len(d.get('extension_options', {}).get('correlation_candidate_definition_ids', []))
        )
        id_remap = {}  # old definition ID -> new definition ID
        created = 0
        failed = 0
        for defn in sorted_defs:
            old_id = defn.get('metadata', {}).get('id')
            def_name = defn.get('metadata', {}).get('name', '?')
            try:
                payload = build_definition_payload(defn, new_ds_id, id_remap=id_remap)
                response = create_pulse_definition(server_url, token, payload)
                new_id = (response.get('metric_definition') or response.get('definition') or {}).get('metadata', {}).get('id')
                if old_id and new_id:
                    id_remap[old_id] = new_id
                created += 1
                results.append({'success': True, 'message': f'  ✅ Created: {def_name}'})
            except Exception as e:
                failed += 1
                results.append({'success': False, 'message': f'  ⚠️ Failed: {def_name} — {str(e)}'})

        force_sign_out(server_url, token)
        results.append({'success': True, 'message': f'🎉 Restore complete! {created} created' + (f', {failed} failed' if failed else '')})

        return jsonify({
            'success': True,
            'results': results,
            'summary': f'Restored {created} of {definition_count} definitions to project "{restore_project}"',
            'datasource_web_url': ds_web_url,
            'datasource_name': datasource_name,
            'project': restore_project,
            'created': created,
            'failed': failed
        })

    except Exception as e:
        tb_str = traceback.format_exc()
        return jsonify({'success': False, 'error': str(e), 'traceback': tb_str})


@app.route('/validate-custom-calendar', methods=['POST'])
def validate_custom_calendar():
    """Validate a custom calendar CSV file against Pulse custom calendar rules."""
    try:
        if 'csv_file' not in request.files:
            return jsonify({'success': False, 'error': 'No CSV file provided'})

        csv_file = request.files['csv_file']
        if csv_file.filename == '':
            return jsonify({'success': False, 'error': 'No file selected'})

        col_date = request.form.get('col_date', 'Date').strip()
        col_day = request.form.get('col_day', 'Day of Year').strip()
        col_week = request.form.get('col_week', 'Week of Year').strip()
        col_month = request.form.get('col_month', 'Month of Year').strip()
        col_month_name = request.form.get('col_month_name', 'Month Name').strip()
        col_quarter = request.form.get('col_quarter', 'Quarter').strip()
        col_year = request.form.get('col_year', 'Year').strip()

        content = csv_file.read().decode('utf-8-sig')
        reader = csv.DictReader(io.StringIO(content))
        rows = list(reader)

        errors = []
        warnings = []

        # Check required columns exist
        if not rows:
            return jsonify({'success': False, 'error': 'CSV file is empty'})

        required_cols = {
            col_date: 'Reference Date',
            col_day: 'Day of Year',
            col_week: 'Week of Year',
            col_month: 'Month of Year',
            col_month_name: 'Month Name',
            col_quarter: 'Quarter of Year',
            col_year: 'Year',
        }
        actual_cols = set(reader.fieldnames or [])
        for col, label in required_cols.items():
            if col not in actual_cols:
                errors.append(f"Missing required column '{col}' ({label})")
        if errors:
            return jsonify({'success': False, 'errors': errors, 'warnings': warnings, 'row_count': 0})

        # Parse all rows
        SUPPORTED_DATE_FORMATS = ['%Y-%m-%d', '%m/%d/%Y', '%m/%d/%y']
        parsed = []
        for i, row in enumerate(rows, start=2):
            row_errors = []
            date_val = row.get(col_date, '').strip()
            parsed_date = None
            for fmt in SUPPORTED_DATE_FORMATS:
                try:
                    parsed_date = datetime.strptime(date_val, fmt).date()
                    break
                except ValueError:
                    continue
            if parsed_date is None:
                row_errors.append(f"Row {i}: Invalid date '{date_val}' in '{col_date}' — expected YYYY-MM-DD, M/D/YYYY, or M/D/YY")

            def parse_int(field_name, row=row, i=i, row_errors=row_errors):
                val = row.get(field_name, '').strip()
                if val == '':
                    row_errors.append(f"Row {i}: Missing value for '{field_name}'")
                    return None
                try:
                    return int(float(val))
                except (ValueError, TypeError):
                    row_errors.append(f"Row {i}: Non-numeric value '{val}' in '{field_name}'")
                    return None

            day_of_year = parse_int(col_day)
            week_of_year = parse_int(col_week)
            month_of_year = parse_int(col_month)
            quarter_of_year = parse_int(col_quarter)
            year_val = parse_int(col_year)
            month_name = row.get(col_month_name, '').strip()
            if month_name == '':
                row_errors.append(f"Row {i}: Empty month name in '{col_month_name}'")

            errors.extend(row_errors)
            if row_errors:
                parsed.append(None)
            else:
                parsed.append({
                    'row': i,
                    'date': parsed_date,
                    'day_of_year': day_of_year,
                    'week_of_year': week_of_year,
                    'month_of_year': month_of_year,
                    'month_name': month_name,
                    'quarter_of_year': quarter_of_year,
                    'year': year_val,
                })

        # Stop early if there were parse errors — deeper validation won't be reliable
        if errors:
            return jsonify({
                'success': False,
                'errors': errors,
                'warnings': warnings,
                'row_count': len(rows),
            })

        # Sort by Gregorian date ascending for sequential validation
        parsed.sort(key=lambda r: r['date'])

        # Build month-name map (monthOfYear -> name) for consistency checks
        month_name_map = {}
        for entry in parsed:
            mon = entry['month_of_year']
            name = entry['month_name']
            if mon not in month_name_map:
                month_name_map[mon] = name
            elif month_name_map[mon] != name:
                errors.append(
                    f"Row {entry['row']}: Month name inconsistency — month {mon} is '{name}' "
                    f"but was previously '{month_name_map[mon]}'"
                )

        # Check month names are unique across different months
        name_to_month = {}
        for mon, name in month_name_map.items():
            if name in name_to_month:
                errors.append(
                    f"Month name '{name}' is used for both month {name_to_month[name]} and month {mon} — each month must have a unique name"
                )
            else:
                name_to_month[name] = mon

        # Validate initial entry
        first = parsed[0]
        if first['day_of_year'] < 1 or first['week_of_year'] < 1 or first['month_of_year'] < 1 or first['quarter_of_year'] < 1 or first['year'] < 1:
            errors.append(f"Row {first['row']}: First entry has non-positive value — all fields must be >= 1")

        if first['month_of_year'] < first['quarter_of_year']:
            errors.append(f"Row {first['row']}: Initial entry has MonthOfYear ({first['month_of_year']}) < QuarterOfYear ({first['quarter_of_year']}) — not enough months to support this quarter")

        if first['quarter_of_year'] > 4:
            errors.append(f"Row {first['row']}: Initial QuarterOfYear ({first['quarter_of_year']}) > 4 — quarters must be 1–4")

        # Validate WeekOfYear for initial entry
        day_of_year_init = first['day_of_year']
        days_in_week = 7
        min_week = (day_of_year_init - 1) // days_in_week + 1
        max_week = min_week if (day_of_year_init % days_in_week == 1) else min_week + 1
        if first['week_of_year'] not in (min_week, max_week):
            errors.append(
                f"Row {first['row']}: Initial WeekOfYear ({first['week_of_year']}) is invalid for DayOfYear {day_of_year_init} — valid values are {min_week} or {max_week}"
            )

        from datetime import timedelta

        # Build date-lookup set for gap detection
        date_set = {entry['date'] for entry in parsed}
        prev_date = None
        for entry in parsed:
            d = entry['date']
            if prev_date is not None:
                expected_next = prev_date + timedelta(days=1)
                if d != expected_next:
                    errors.append(
                        f"Row {entry['row']}: Gap in Gregorian dates — expected {expected_next} after {prev_date}, got {d}"
                    )
            prev_date = d

        # Check for duplicate dates
        seen_dates = {}
        for entry in parsed:
            d = entry['date']
            if d in seen_dates:
                errors.append(f"Row {entry['row']}: Duplicate date {d} (also on row {seen_dates[d]})")
            else:
                seen_dates[d] = entry['row']

        # Sequential entry-pair validation
        for i in range(1, len(parsed)):
            prev = parsed[i - 1]
            curr = parsed[i]
            row = curr['row']

            # DayOfYear must increment by 1, or reset to 1 on new year
            if curr['day_of_year'] != prev['day_of_year'] + 1:
                if not (curr['day_of_year'] == 1 and curr['year'] == prev['year'] + 1):
                    errors.append(
                        f"Row {row}: DayOfYear does not increment correctly — prev {prev['day_of_year']}, curr {curr['day_of_year']} (date: {curr['date']})"
                    )

            # WeekOfYear must stay same, increment by 1, or reset to 1 on new year
            if curr['week_of_year'] != prev['week_of_year']:
                if curr['week_of_year'] != prev['week_of_year'] + 1:
                    if not (curr['week_of_year'] == 1 and curr['year'] == prev['year'] + 1):
                        errors.append(
                            f"Row {row}: WeekOfYear does not increment correctly — prev {prev['week_of_year']}, curr {curr['week_of_year']} (date: {curr['date']})"
                        )
                # Only mid-year weeks must be exactly 7 days.
                # The first and last week of a fiscal year can be shorter because they
                # share days with the adjacent year (e.g. Week 53 = 2 days, next year's
                # Week 1 = 5 days; together they form a complete 7-day week).
                is_year_rollover = curr['week_of_year'] == 1 and curr['year'] == prev['year'] + 1
                max_week_in_prev_year = max(
                    e['week_of_year'] for e in parsed if e['year'] == prev['year']
                )
                prev_is_boundary_week = (
                    prev['week_of_year'] == 1 or                        # first week of year
                    prev['week_of_year'] == max_week_in_prev_year        # last week of year
                )
                if not is_year_rollover and not prev_is_boundary_week:
                    week_day_count = sum(
                        1 for e in parsed
                        if e['year'] == prev['year'] and e['week_of_year'] == prev['week_of_year']
                    )
                    if week_day_count != days_in_week:
                        errors.append(
                            f"Row {row}: Week {prev['week_of_year']} of year {prev['year']} has {week_day_count} day(s) instead of 7 — only the first and last week of a year may be shorter (date: {curr['date']})"
                        )

            # MonthOfYear must stay same, increment by 1, or reset to 1 on new year
            if curr['month_of_year'] != prev['month_of_year']:
                if curr['month_of_year'] != prev['month_of_year'] + 1:
                    if not (curr['month_of_year'] == 1 and curr['year'] == prev['year'] + 1):
                        errors.append(
                            f"Row {row}: MonthOfYear does not increment correctly — prev {prev['month_of_year']}, curr {curr['month_of_year']} (date: {curr['date']})"
                        )

            # QuarterOfYear validation
            if curr['quarter_of_year'] != prev['quarter_of_year']:
                # Quarter change must coincide with a month change
                if curr['month_of_year'] == prev['month_of_year']:
                    errors.append(
                        f"Row {row}: Quarter changed without a new month starting (date: {curr['date']})"
                    )
                if curr['quarter_of_year'] != prev['quarter_of_year'] + 1:
                    if not (curr['quarter_of_year'] == 1 and curr['year'] == prev['year'] + 1):
                        errors.append(
                            f"Row {row}: QuarterOfYear does not increment correctly — prev {prev['quarter_of_year']}, curr {curr['quarter_of_year']} (date: {curr['date']})"
                        )
                if curr['quarter_of_year'] > 4:
                    errors.append(f"Row {row}: QuarterOfYear ({curr['quarter_of_year']}) > 4 — too many quarters in year {curr['year']} (date: {curr['date']})")

            # Year validation
            if curr['year'] != prev['year']:
                if curr['year'] != prev['year'] + 1:
                    errors.append(
                        f"Row {row}: Year does not increment correctly — prev {prev['year']}, curr {curr['year']} (date: {curr['date']})"
                    )
                # New year must start all period fields at 1
                if curr['day_of_year'] != 1 or curr['week_of_year'] != 1 or curr['month_of_year'] != 1 or curr['quarter_of_year'] != 1:
                    errors.append(
                        f"Row {row}: New year must start with DayOfYear=1, WeekOfYear=1, MonthOfYear=1, QuarterOfYear=1 "
                        f"(got {curr['day_of_year']}, {curr['week_of_year']}, {curr['month_of_year']}, {curr['quarter_of_year']}) (date: {curr['date']})"
                    )
                # Previous year must have ended with QuarterOfYear=4
                if prev['quarter_of_year'] != 4:
                    errors.append(
                        f"Row {row}: Year {prev['year']} ended with QuarterOfYear={prev['quarter_of_year']} — must end at quarter 4 (date: {curr['date']})"
                    )

        # Check calendar extends through today
        today = datetime.today().date()
        last = parsed[-1]
        if last['date'] < today:
            errors.append(
                f"Calendar ends on {last['date']} but today is {today} — "
                f"the calendar must extend through the current date"
            )

        # Check at least 2 complete fiscal years of historical data exist before today
        complete_past_years = []
        for yr in sorted({e['year'] for e in parsed}):
            yr_entries = [e for e in parsed if e['year'] == yr]
            last_day_of_yr = yr_entries[-1]['date']
            if last_day_of_yr < today:
                complete_past_years.append(yr)
        if len(complete_past_years) < 2:
            errors.append(
                f"Not enough historical data — only {len(complete_past_years)} complete fiscal year(s) "
                f"exist before today ({today}): {complete_past_years if complete_past_years else 'none'}. "
                f"Pulse requires at least 2 complete years of historical data"
            )

        # Summary stats
        years = sorted({e['year'] for e in parsed})
        date_range_start = parsed[0]['date']
        date_range_end = parsed[-1]['date']

        is_valid = len(errors) == 0
        return jsonify({
            'success': True,
            'is_valid': is_valid,
            'errors': errors,
            'warnings': warnings,
            'row_count': len(rows),
            'years': years,
            'date_range_start': str(date_range_start),
            'date_range_end': str(date_range_end),
        })

    except Exception as e:
        tb_str = traceback.format_exc()
        return jsonify({'success': False, 'error': str(e), 'traceback': tb_str})


if __name__ == '__main__':
    # Run the Flask development server
    # Use PORT environment variable for Heroku, default to 3000 for local development
    port = int(os.environ.get('PORT', 3000))
    app.run(debug=False, host='0.0.0.0', port=port)
