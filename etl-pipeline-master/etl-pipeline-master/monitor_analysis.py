#!/usr/bin/env python3
"""
Monitor script for Sarek analyses
"""

import requests
import time
import sys
import json

SERVICE_URL = "http://localhost:8000"

def get_status(analysis_id):
    """Get analysis status"""
    try:
        response = requests.get(f"{SERVICE_URL}/status/{analysis_id}")
        if response.status_code == 200:
            return response.json()
        else:
            return {"error": f"HTTP {response.status_code}: {response.text}"}
    except Exception as e:
        return {"error": str(e)}

def get_logs(analysis_id, lines=20):
    """Get recent logs"""
    try:
        response = requests.get(f"{SERVICE_URL}/logs/{analysis_id}?lines={lines}")
        if response.status_code == 200:
            return response.json()
        else:
            return {"error": f"HTTP {response.status_code}: {response.text}"}
    except Exception as e:
        return {"error": str(e)}

def monitor_analysis(analysis_id, refresh_interval=30):
    """Monitor an analysis with live updates"""
    print(f"Monitoring analysis: {analysis_id}")
    print(f"Refresh interval: {refresh_interval} seconds")
    print("Press Ctrl+C to stop monitoring")
    print("=" * 80)
    
    try:
        while True:
            # Clear screen (works on most terminals)
            print("\033[2J\033[H", end="")
            
            # Get status
            status = get_status(analysis_id)
            print(f"Analysis ID: {analysis_id}")
            print(f"Time: {time.strftime('%Y-%m-%d %H:%M:%S')}")
            print("-" * 40)
            
            if "error" not in status:
                print(f"Status: {status['status']}")
                print(f"Message: {status['message']}")
                if status.get('started_at'):
                    print(f"Started: {status['started_at']}")
                if status.get('completed_at'):
                    print(f"Completed: {status['completed_at']}")
                if status.get('output_path'):
                    print(f"Output: {status['output_path']}")
            else:
                print(f"Error: {status['error']}")
            
            print("-" * 40)
            
            # Get recent logs
            logs = get_logs(analysis_id, lines=15)
            if "error" not in logs:
                print(f"Recent logs ({logs.get('showing_lines', 0)}/{logs.get('total_lines', 0)} lines):")
                print(logs.get('logs', 'No logs available'))
            else:
                print(f"Log error: {logs['error']}")
            
            print("=" * 80)
            
            # Check if analysis is complete
            if "error" not in status and status['status'] in ['completed', 'failed']:
                print(f"\nAnalysis {status['status']}!")
                break
            
            time.sleep(refresh_interval)
            
    except KeyboardInterrupt:
        print("\nMonitoring stopped by user")

def list_analyses():
    """List all analyses"""
    try:
        response = requests.get(f"{SERVICE_URL}/status")
        if response.status_code == 200:
            analyses = response.json()
            print("All analyses:")
            print("-" * 40)
            for analysis_id, info in analyses.items():
                print(f"ID: {analysis_id}")
                print(f"  Status: {info['status']}")
                print(f"  Message: {info['message']}")
                if info.get('started_at'):
                    print(f"  Started: {info['started_at']}")
                print()
        else:
            print(f"Error: HTTP {response.status_code}: {response.text}")
    except Exception as e:
        print(f"Error: {e}")

def main():
    if len(sys.argv) < 2:
        print("Usage:")
        print("  python monitor_analysis.py <analysis_id>        - Monitor specific analysis")
        print("  python monitor_analysis.py list                 - List all analyses")
        print("  python monitor_analysis.py <analysis_id> <sec>  - Monitor with custom interval")
        return
    
    if sys.argv[1] == "list":
        list_analyses()
        return
    
    analysis_id = sys.argv[1]
    refresh_interval = int(sys.argv[2]) if len(sys.argv) > 2 else 30
    
    monitor_analysis(analysis_id, refresh_interval)

if __name__ == "__main__":
    main() 