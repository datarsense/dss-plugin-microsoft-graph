# Intune Device Installed Apps Connector

## Overview

This connector retrieves applications detected by Microsoft Intune and the managed devices associated with each application. Each output row represents one application-device association.

The connector follows Microsoft Graph pagination for both the detected application list and each application's managed-device list. Large tenants can therefore require many API requests.

This reports applications detected by Intune on managed devices. It is not a complete inventory of every program installed on every PC. The user fields are those reported for the managed device and do not necessarily identify who installed or last used the application.

## Requirements

Configure the plugin's Tenant ID, Client ID, and Client Secret. The tenant must have an active Intune license. The registered application needs the Microsoft Graph application permission `DeviceManagementManagedDevices.Read.All`, with admin consent granted.

## Configuration

Choose **Normalized table** or **JSON** as the output format.

### Normalized table

One row per detected app-device association, with these columns:

| Column | Description |
|---|---|
| `device_id` | Managed device ID |
| `device_name` | Device name |
| `user_id` | Associated user ID, if present |
| `user_principal_name` | Associated user's UPN, if present |
| `operating_system` | Device operating system |
| `os_version` | Device OS version |
| `last_sync_datetime` | Last Intune sync time |
| `app_id` | Detected application ID |
| `app_name` | Application display name |
| `app_version` | Detected application version |
| `app_publisher` | Application publisher |
| `app_platform` | Application platform |
| `app_device_count` | Device count reported by Graph for the application |

### JSON

One row per association with a `record_json` column containing the application and device objects returned by Graph.
