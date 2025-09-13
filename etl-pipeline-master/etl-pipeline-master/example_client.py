#!/usr/bin/env python3

import requests
import time
import json
from typing import Dict, Any

# Service configuration
SERVICE_URL = "http://localhost:8000"

def submit_analysis(analysis_data: Dict[str, Any]) -> Dict[str, Any]:
    """Submit a new analysis request"""
    response = requests.post(f"{SERVICE_URL}/analyze", json=analysis_data)
    response.raise_for_status()
    return response.json()

def submit_single_fastq_analysis(analysis_data: Dict[str, Any]) -> Dict[str, Any]:
    """Submit a new single FASTQ analysis request"""
    response = requests.post(f"{SERVICE_URL}/analyze-single", json=analysis_data)
    response.raise_for_status()
    return response.json()

def get_analysis_status(analysis_id: str) -> Dict[str, Any]:
    """Get the status of an analysis"""
    response = requests.get(f"{SERVICE_URL}/status/{analysis_id}")
    response.raise_for_status()
    return response.json()

def wait_for_completion(analysis_id: str, check_interval: int = 30) -> Dict[str, Any]:
    """Wait for analysis to complete, checking status periodically"""
    print(f"Waiting for analysis {analysis_id} to complete...")
    
    while True:
        status_info = get_analysis_status(analysis_id)
        status = status_info["status"]
        
        print(f"Current status: {status} - {status_info['message']}")
        
        if status in ["completed", "failed"]:
            return status_info
        
        time.sleep(check_interval)

def main():
    # Example paired-end analysis request
    paired_end_request = {
        "analysis_id": "paired_example_001",
        "patient_id": "PATIENT_001",
        "sample_name": "sample_001",
        "sex": "XX",
        "status": 0,  # 0 = normal, 1 = tumor
        "lane": "L1",
        "fastq_1_url": "https://example-bucket.s3.amazonaws.com/samples/sample_001_R1.fastq.gz",
        "fastq_2_url": "https://example-bucket.s3.amazonaws.com/samples/sample_001_R2.fastq.gz",
        "genome": "GATK.GRCh38",
        "email": "user@example.com"
    }
    
    # Example single FASTQ analysis request
    single_fastq_request = {
        "analysis_id": "single_example_001",
        "patient_id": "PATIENT_002",
        "sample_name": "single_sample_001",
        "sex": "XY",
        "status": 0,
        "lane": "L1",
        "fastq_url": "https://example-bucket.s3.amazonaws.com/samples/single_sample_001.fastq.gz",
        "genome": "GATK.GRCh38",
        "email": "user@example.com"
    }
    
    try:
        # Check service health
        health_response = requests.get(f"{SERVICE_URL}/health")
        health_response.raise_for_status()
        health_info = health_response.json()
        
        print("Service Health Check:")
        print(json.dumps(health_info, indent=2))
        print()
        
        if not health_info.get("nextflow_available", False):
            print("WARNING: Nextflow is not available. The pipeline will fail.")
            return
        
        # Ask user which analysis type to run
        print("Choose analysis type:")
        print("1. Paired-end FASTQ analysis (2 files)")
        print("2. Single FASTQ analysis (1 file)")
        choice = input("Enter choice (1 or 2): ").strip()
        
        if choice == "1":
            print("\nSubmitting paired-end analysis request...")
            result = submit_analysis(paired_end_request)
            analysis_id = paired_end_request["analysis_id"]
        elif choice == "2":
            print("\nSubmitting single FASTQ analysis request...")
            result = submit_single_fastq_analysis(single_fastq_request)
            analysis_id = single_fastq_request["analysis_id"]
        else:
            print("Invalid choice. Defaulting to paired-end analysis.")
            result = submit_analysis(paired_end_request)
            analysis_id = paired_end_request["analysis_id"]
        
        print(f"Analysis submitted: {result}")
        print()
        
        # Monitor progress
        final_status = wait_for_completion(analysis_id)
        
        print("\nFinal Result:")
        print(json.dumps(final_status, indent=2, default=str))
        
        if final_status["status"] == "completed":
            print(f"\nAnalysis completed successfully!")
            print(f"Results available in: {final_status['output_path']}")
        else:
            print(f"\nAnalysis failed: {final_status['message']}")
            
    except requests.exceptions.RequestException as e:
        print(f"Error communicating with service: {e}")
    except KeyboardInterrupt:
        print("\nInterrupted by user")

if __name__ == "__main__":
    main() 