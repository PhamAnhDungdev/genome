#!/usr/bin/env python3

import os
import uuid
import asyncio
import logging
import tempfile
import shutil
from datetime import datetime
from pathlib import Path
from typing import List, Optional
import subprocess

from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, HttpUrl
import uvicorn

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Sarek Pipeline Service",
    description="Service for running nf-core/sarek variant calling pipeline with DeepVariant",
    version="1.0.0"
)

class SarekRequest(BaseModel):
    analysis_id: str
    patient_id: str
    sample_name: str
    sex: str = "XX"  # XX or XY
    status: int = 0  # 0 = normal, 1 = tumor
    lane: str = "L1"
    fastq_1_url: HttpUrl
    fastq_2_url: Optional[HttpUrl] = None  # For single-end sequencing
    genome: str = "GATK.GRCh38"  # Default genome
    email: Optional[str] = None  # For notifications

class SarekResponse(BaseModel):
    analysis_id: str
    status: str
    message: str
    output_path: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None

# In-memory storage for job status (in production, use a database)
job_status = {}

# Configuration
WORK_DIR = Path.cwd() / "sarek_work"
OUTPUT_DIR = Path.cwd() / "sarek_results"
NEXTFLOW_PATH = "nextflow"  # Assumes nextflow is in PATH

# Ensure directories exist
WORK_DIR.mkdir(exist_ok=True)
OUTPUT_DIR.mkdir(exist_ok=True)

def download_file_from_s3(url: str, local_path: Path) -> bool:
    """Download file from S3 URL to local path"""
    try:
        # Using wget to download files (you might want to use boto3 for better S3 integration)
        cmd = ["wget", "-O", str(local_path), str(url)]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to download {url}: {e.stderr}")
        return False

def create_samplesheet(request: SarekRequest, work_dir: Path) -> Path:
    """Create a CSV samplesheet for Sarek pipeline"""
    samplesheet_path = work_dir / "samplesheet.csv"
    
    # Download FASTQ files to local directory
    fastq_dir = work_dir / "fastq"
    fastq_dir.mkdir(exist_ok=True)
    
    # Download R1
    fastq_1_local = fastq_dir / f"{request.sample_name}_R1.fastq.gz"
    if not download_file_from_s3(str(request.fastq_1_url), fastq_1_local):
        raise Exception(f"Failed to download R1 file from {request.fastq_1_url}")
    
    # Download R2 if provided
    fastq_2_local = None
    if request.fastq_2_url:
        fastq_2_local = fastq_dir / f"{request.sample_name}_R2.fastq.gz"
        if not download_file_from_s3(str(request.fastq_2_url), fastq_2_local):
            raise Exception(f"Failed to download R2 file from {request.fastq_2_url}")
    
    # Create samplesheet content with complete Sarek format including sex and status
    if fastq_2_local:
        # Paired-end format
        header = "patient,sample,sex,status,lane,fastq_1,fastq_2"
        row = f"{request.patient_id},{request.sample_name},{request.sex},{request.status},{request.lane},{fastq_1_local},{fastq_2_local}"
    else:
        # Single-end format
        header = "patient,sample,sex,status,lane,fastq_1"
        row = f"{request.patient_id},{request.sample_name},{request.sex},{request.status},{request.lane},{fastq_1_local}"
    
    samplesheet_content = f"{header}\n{row}\n"
    
    # Write samplesheet
    with open(samplesheet_path, 'w') as f:
        f.write(samplesheet_content)
    
    logger.info(f"Created samplesheet: {samplesheet_path}")
    return samplesheet_path

async def run_sarek_pipeline(request: SarekRequest):
    """Run the Sarek pipeline with DeepVariant"""
    analysis_id = request.analysis_id
    logger.info(f"Starting Sarek pipeline for analysis {analysis_id}")
    
    # Update job status
    job_status[analysis_id]["status"] = "running"
    job_status[analysis_id]["started_at"] = datetime.now()
    
    try:
        # Create work directory for this analysis
        work_dir = WORK_DIR / analysis_id
        work_dir.mkdir(exist_ok=True)
        
        # Create output directory for this analysis
        output_dir = OUTPUT_DIR / analysis_id
        output_dir.mkdir(exist_ok=True)
        
        # Create samplesheet
        samplesheet_path = create_samplesheet(request, work_dir)
        
        # Prepare Nextflow command
        cmd = [
            NEXTFLOW_PATH, "run", ".",
            "-profile", "docker",  # Use docker profile (change to singularity if needed)
            "-c", "custom_resources.config",  # Include custom configuration for AWS timeouts
            "--input", str(samplesheet_path),
            "--outdir", str(output_dir),
            "--tools", "deepvariant",  # Use DeepVariant for variant calling
            "--genome", request.genome,
            "-work-dir", str(work_dir / "nextflow_work"),
            "-resume"  # Allow resuming if pipeline fails
        ]
        
        # Add additional parameters for better resource management
        cmd.extend([
            "--max_cpus", "14",
            "--max_memory", "14.GB",
            "--max_time", "240.h"
        ])
        
        logger.info(f"Running command: {' '.join(cmd)}")
        
        # Create log file for this analysis
        log_file = work_dir / "nextflow_execution.log"
        
        # Run the pipeline with better process management
        with open(log_file, 'w') as log_f:
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=log_f,
                stderr=asyncio.subprocess.STDOUT,  # Redirect stderr to stdout
                cwd=Path.cwd()
            )
            
            # Log that process started
            logger.info(f"Nextflow process started with PID {process.pid} for analysis {analysis_id}")
            job_status[analysis_id]["message"] = f"Pipeline running (PID: {process.pid})"
            
            # Wait for completion
            return_code = await process.wait()
        
        # Read the log file to get output
        log_content = ""
        if log_file.exists():
            with open(log_file, 'r') as f:
                log_content = f.read()
        
        if return_code == 0:
            # Pipeline completed successfully
            job_status[analysis_id]["status"] = "completed"
            job_status[analysis_id]["completed_at"] = datetime.now()
            job_status[analysis_id]["output_path"] = str(output_dir)
            job_status[analysis_id]["message"] = "Pipeline completed successfully"
            
            logger.info(f"Pipeline completed successfully for analysis {analysis_id}")
            
            # TODO: Add notification logic here (email, webhook, queue message, etc.)
            if request.email:
                logger.info(f"Would send notification to {request.email} for analysis {analysis_id}")
                
        else:
            # Pipeline failed
            job_status[analysis_id]["status"] = "failed"
            job_status[analysis_id]["completed_at"] = datetime.now()
            job_status[analysis_id]["message"] = f"Pipeline failed with return code {return_code}"
            
            logger.error(f"Pipeline failed for analysis {analysis_id} with return code {return_code}")
            logger.error(f"Last 1000 chars of log: {log_content[-1000:]}")
            
    except Exception as e:
        # Handle any other errors
        job_status[analysis_id]["status"] = "failed"
        job_status[analysis_id]["completed_at"] = datetime.now()
        job_status[analysis_id]["message"] = f"Error: {str(e)}"
        
        logger.error(f"Error running pipeline for analysis {analysis_id}: {str(e)}")

@app.post("/analyze", response_model=SarekResponse)
async def submit_analysis(request: SarekRequest, background_tasks: BackgroundTasks):
    """Submit a new variant calling analysis request"""
    
    # Validate analysis_id uniqueness
    if request.analysis_id in job_status:
        raise HTTPException(status_code=400, detail=f"Analysis ID {request.analysis_id} already exists")
    
    # Initialize job status
    job_status[request.analysis_id] = {
        "status": "queued",
        "message": "Analysis queued for processing",
        "started_at": None,
        "completed_at": None,
        "output_path": None
    }
    
    # Add the pipeline execution to background tasks
    background_tasks.add_task(run_sarek_pipeline, request)
    
    return SarekResponse(
        analysis_id=request.analysis_id,
        status="queued",
        message="Analysis submitted successfully and queued for processing"
    )

@app.get("/logs/{analysis_id}")
async def get_analysis_logs(analysis_id: str, lines: Optional[int] = 50):
    """Get the latest logs from a running or completed analysis"""
    
    if analysis_id not in job_status:
        raise HTTPException(status_code=404, detail=f"Analysis ID {analysis_id} not found")
    
    log_file = WORK_DIR / analysis_id / "nextflow_execution.log"
    
    if not log_file.exists():
        return {"analysis_id": analysis_id, "logs": "No logs available yet"}
    
    try:
        with open(log_file, 'r') as f:
            all_lines = f.readlines()
            
        # Get the last N lines
        recent_lines = all_lines[-lines:] if len(all_lines) > lines else all_lines
        
        return {
            "analysis_id": analysis_id,
            "total_lines": len(all_lines),
            "showing_lines": len(recent_lines),
            "logs": "".join(recent_lines)
        }
        
    except Exception as e:
        return {"analysis_id": analysis_id, "error": f"Could not read logs: {str(e)}"}

@app.get("/status/{analysis_id}", response_model=SarekResponse)
async def get_analysis_status(analysis_id: str):
    """Get the status of a specific analysis"""
    
    if analysis_id not in job_status:
        raise HTTPException(status_code=404, detail=f"Analysis ID {analysis_id} not found")
    
    status_info = job_status[analysis_id]
    
    # Add additional runtime information for running processes
    extra_info = ""
    if status_info["status"] == "running":
        # Check if log file exists and get some stats
        log_file = WORK_DIR / analysis_id / "nextflow_execution.log"
        if log_file.exists():
            try:
                with open(log_file, 'r') as f:
                    lines = f.readlines()
                extra_info = f" | Log lines: {len(lines)}"
            except:
                pass
    
    return SarekResponse(
        analysis_id=analysis_id,
        status=status_info["status"],
        message=status_info["message"] + extra_info,
        output_path=status_info.get("output_path"),
        started_at=status_info.get("started_at"),
        completed_at=status_info.get("completed_at")
    )

@app.get("/status")
async def get_all_analyses():
    """Get status of all analyses"""
    return job_status

@app.delete("/analysis/{analysis_id}")
async def delete_analysis(analysis_id: str):
    """Delete analysis results and cleanup"""
    
    if analysis_id not in job_status:
        raise HTTPException(status_code=404, detail=f"Analysis ID {analysis_id} not found")
    
    # Remove from job status
    del job_status[analysis_id]
    
    # Cleanup directories
    work_dir = WORK_DIR / analysis_id
    output_dir = OUTPUT_DIR / analysis_id
    
    if work_dir.exists():
        shutil.rmtree(work_dir)
    
    if output_dir.exists():
        shutil.rmtree(output_dir)
    
    return {"message": f"Analysis {analysis_id} deleted successfully"}

@app.get("/")
async def root():
    """Health check endpoint"""
    return {"message": "Sarek Pipeline Service is running", "version": "1.0.0"}

@app.get("/health")
async def health_check():
    """Detailed health check"""
    # Check if nextflow is available
    try:
        result = subprocess.run([NEXTFLOW_PATH, "-version"], capture_output=True, text=True)
        nextflow_available = result.returncode == 0
        nextflow_version = result.stdout.strip() if nextflow_available else "Not available"
    except FileNotFoundError:
        nextflow_available = False
        nextflow_version = "Not found"
    
    return {
        "status": "healthy",
        "nextflow_available": nextflow_available,
        "nextflow_version": nextflow_version,
        "work_directory": str(WORK_DIR),
        "output_directory": str(OUTPUT_DIR),
        "active_jobs": len([j for j in job_status.values() if j["status"] in ["queued", "running"]])
    }

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000) 