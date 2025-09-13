#!/bin/bash

# Airflow Deployment Script
# This script stops existing Airflow processes and starts new ones

set -e  # Exit on any error

# Configuration (can be overridden by environment variables)
AIRFLOW_PATH=${AIRFLOW_PATH:-"/home/thtn/workspace/airflow"}
REPO_SSH_KEY_PATH=${REPO_SSH_KEY_PATH:-"/home/thtn/.ssh/id_rsa_repo"}
LOG_FILE=${LOG_FILE:-"/tmp/airflow_deploy.log"}

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Logging function
log() {
    echo -e "${GREEN}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

error() {
    echo -e "${RED}[ERROR $(date '+%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

warn() {
    echo -e "${YELLOW}[WARN $(date '+%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

# Function to check if process is running
is_process_running() {
    local process_name="$1"
    pgrep -f "$process_name" > /dev/null 2>&1
}

# Function to stop Airflow processes
stop_airflow() {
    log "Stopping Airflow processes..."
    
    # List of Airflow processes to stop
    local processes=("airflow standalone" "airflow scheduler" "airflow webserver" "airflow triggerer")
    
    for process in "${processes[@]}"; do
        if is_process_running "$process"; then
            log "Stopping $process..."
            pkill -f "$process" || true
        else
            warn "$process is not running"
        fi
    done
    
    # Wait for processes to stop gracefully
    log "Waiting for processes to stop..."
    sleep 10
    
    # Force kill if still running
    for process in "${processes[@]}"; do
        if is_process_running "$process"; then
            warn "Force killing $process..."
            pkill -9 -f "$process" || true
        fi
    done
    
    log "All Airflow processes stopped"
}

# Function to setup SSH for git operations
setup_ssh() {
    log "Setting up SSH for repository access..."
    
    # Start SSH agent
    eval "$(ssh-agent -s)"
    
    # Add SSH key
    if [ -f "$REPO_SSH_KEY_PATH" ]; then
        ssh-add "$REPO_SSH_KEY_PATH"
        log "SSH key added successfully"
    else
        error "SSH key not found at $REPO_SSH_KEY_PATH"
        exit 1
    fi
    
    # Add GitHub to known hosts
    ssh-keyscan -H github.com >> ~/.ssh/known_hosts 2>/dev/null || true
}

# Function to update code
update_code() {
    log "Updating code from repository..."
    
    if [ ! -d "$AIRFLOW_PATH" ]; then
        error "Airflow directory not found at $AIRFLOW_PATH"
        exit 1
    fi
    
    cd "$AIRFLOW_PATH"
    
    # Backup current state
    local backup_branch="backup-$(date +%Y%m%d-%H%M%S)"
    git checkout -b "$backup_branch" || true
    git checkout master
    
    # Pull latest changes
    git fetch origin
    git reset --hard origin/master
    
    log "Code updated successfully"
}

# Function to install dependencies
install_dependencies() {
    log "Installing/updating dependencies..."
    
    cd "$AIRFLOW_PATH"
    
    if command -v uv &> /dev/null; then
        uv sync
        log "Dependencies installed with uv"
    else
        error "uv not found. Please install uv first."
        exit 1
    fi
}

# Function to start Airflow
start_airflow() {
    log "Starting Airflow..."
    
    cd "$AIRFLOW_PATH"
    
    # Start Airflow standalone in background
    nohup uv run airflow standalone > airflow.log 2>&1 &
    local airflow_pid=$!
    
    log "Airflow started with PID: $airflow_pid"
    
    # Wait for startup
    log "Waiting for Airflow to start up..."
    sleep 15
    
    # Check if processes are running
    if is_process_running "airflow"; then
        log "Airflow started successfully!"
        log "Running processes:"
        ps aux | grep -E "(airflow|python)" | grep -v grep || true
    else
        error "Failed to start Airflow"
        exit 1
    fi
}

# Function to health check
health_check() {
    log "Performing health check..."
    
    # Check if webserver is responding (assuming default port 8080)
    local max_attempts=30
    local attempt=1
    
    while [ $attempt -le $max_attempts ]; do
        if curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/health | grep -q "200"; then
            log "Airflow webserver is healthy!"
            return 0
        fi
        
        log "Attempt $attempt/$max_attempts: Waiting for webserver to be ready..."
        sleep 10
        ((attempt++))
    done
    
    warn "Health check failed - webserver may not be ready yet"
    return 1
}

# Main deployment function
main() {
    log "Starting Airflow deployment..."
    log "Configuration:"
    log "  AIRFLOW_PATH: $AIRFLOW_PATH"
    log "  REPO_SSH_KEY_PATH: $REPO_SSH_KEY_PATH"
    log "  LOG_FILE: $LOG_FILE"
    
    # Stop existing processes
    stop_airflow
    
    # Setup SSH
    setup_ssh
    
    # Update code
    update_code
    
    # Install dependencies
    install_dependencies
    
    # Start Airflow
    start_airflow
    
    # Health check
    health_check || warn "Health check failed, but deployment may still be successful"
    
    log "Deployment completed successfully!"
}

# Run main function
main "$@" 