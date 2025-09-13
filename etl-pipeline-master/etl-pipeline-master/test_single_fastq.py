#!/usr/bin/env python3
"""
Test script for the single FASTQ endpoint
"""

import requests
import json

SERVICE_URL = "http://localhost:8000"

def test_single_fastq_endpoint():
    """Test the new single FASTQ analysis endpoint"""
    
    # Test data for single FASTQ analysis
    single_fastq_request = {
        "analysis_id": "test_single_001",
        "patient_id": "TEST_PATIENT_001",
        "sample_name": "test_single_sample",
        "sex": "XY",
        "status": 0,
        "lane": "L1",
        "fastq_url": "https://test-bucket.s3.amazonaws.com/test_sample.fastq.gz",
        "genome": "GATK.GRCh38",
        "email": "test@example.com"
    }
    
    try:
        print("Testing single FASTQ endpoint...")
        print("Request data:")
        print(json.dumps(single_fastq_request, indent=2))
        print()
        
        # Test health endpoint first
        health_response = requests.get(f"{SERVICE_URL}/health")
        if health_response.status_code == 200:
            print("✅ Service is healthy")
        else:
            print("❌ Service health check failed")
            return
        
        # Test single FASTQ endpoint
        response = requests.post(
            f"{SERVICE_URL}/analyze-single",
            json=single_fastq_request,
            timeout=10
        )
        
        if response.status_code == 200:
            result = response.json()
            print("✅ Single FASTQ endpoint working!")
            print("Response:")
            print(json.dumps(result, indent=2))
            
            # Check status
            status_response = requests.get(f"{SERVICE_URL}/status/{single_fastq_request['analysis_id']}")
            if status_response.status_code == 200:
                status = status_response.json()
                print("\n✅ Status endpoint working!")
                print("Status:")
                print(json.dumps(status, indent=2, default=str))
            else:
                print("❌ Status endpoint failed")
                
        else:
            print(f"❌ Single FASTQ endpoint failed: {response.status_code}")
            print(response.text)
            
    except requests.exceptions.ConnectionError:
        print("❌ Cannot connect to service. Make sure it's running on http://localhost:8000")
    except Exception as e:
        print(f"❌ Test failed: {e}")

if __name__ == "__main__":
    test_single_fastq_endpoint() 