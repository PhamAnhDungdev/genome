#!/bin/bash

# Sarek Pipeline Service Startup Script

set -e

echo "Starting Sarek Pipeline Service..."

# Check if we're in the sarek directory
if [ ! -f "main.nf" ]; then
    echo "Error: Please run this script from the sarek repository directory"
    echo "Expected to find main.nf in current directory"
    exit 1
fi

# Create virtual environment if it doesn't exist
if [ ! -d "sarek_env" ]; then
    echo "Creating Python virtual environment..."
    python3 -m venv sarek_env
fi

# Activate virtual environment
echo "Activating virtual environment..."
source sarek_env/bin/activate

# Check if Python dependencies are installed
echo "Checking Python dependencies..."
python -c "import fastapi, uvicorn, pydantic" 2>/dev/null || {
    echo "Installing Python dependencies..."
    pip install -r requirements.txt
}

# Check if Nextflow is available
echo "Checking Nextflow..."
if ! command -v nextflow &> /dev/null; then
    echo "Error: Nextflow is not installed or not in PATH"
    echo "Please install Nextflow: curl -s https://get.nextflow.io | bash"
    exit 1
fi

# Check Nextflow version
NF_VERSION=$(nextflow -version | grep "nextflow version" | awk '{print $3}')
echo "Found Nextflow version: $NF_VERSION"

# Check if Docker is available and running
echo "Checking Docker..."
if ! command -v docker &> /dev/null; then
    echo "Warning: Docker is not installed. You may need Singularity instead."
elif ! docker ps &> /dev/null; then
    echo "Warning: Docker daemon is not running. Please start Docker."
fi

# Create necessary directories
echo "Creating work directories..."
mkdir -p sarek_work sarek_results

# Start the service
echo "Starting Sarek Pipeline Service on http://localhost:8000"
echo "Press Ctrl+C to stop the service"
echo ""

python sarek_service.py 