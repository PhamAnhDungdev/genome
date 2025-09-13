#!/bin/bash

# Health check script for Python workers
# Usage: ./health_check.sh [--json] [--kill-orphans]

PROJECT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
JSON_OUTPUT=false
KILL_ORPHANS=false

# Parse arguments
for arg in "$@"; do
    case $arg in
        --json)
            JSON_OUTPUT=true
            ;;
        --kill-orphans)
            KILL_ORPHANS=true
            ;;
    esac
done

check_process() {
    local process_pattern="$1"
    local display_name="$2"
    local log_file="$3"
    local expected_dir="$4"
    
    # Find all matching processes
    local pids=$(ps aux | grep "$process_pattern" | grep -v grep | awk '{print $2}')
    local status="stopped"
    local uptime=""
    local memory=""
    local cpu=""
    local last_log=""
    local working_dir=""
    local orphans=()
    
    if [ ! -z "$pids" ]; then
        # Check if any process is in the expected directory
        local valid_pid=""
        for pid in $pids; do
            local cwd=$(pwdx "$pid" 2>/dev/null | cut -d' ' -f2-)
            if [[ "$cwd" == *"$expected_dir"* ]]; then
                valid_pid="$pid"
                working_dir="$cwd"
                break
            else
                orphans+=("$pid:$cwd")
            fi
        done
        
        if [ ! -z "$valid_pid" ]; then
            status="running"
            # Get process start time and calculate uptime
            local start_time=$(ps -o lstart= -p "$valid_pid" 2>/dev/null | xargs -I {} date -d "{}" +%s 2>/dev/null || echo "")
            if [ ! -z "$start_time" ]; then
                local current_time=$(date +%s)
                local uptime_seconds=$((current_time - start_time))
                uptime=$(printf "%dd %02dh %02dm %02ds" $((uptime_seconds/86400)) $((uptime_seconds%86400/3600)) $((uptime_seconds%3600/60)) $((uptime_seconds%60)))
            fi
            
            # Get memory and CPU usage
            memory=$(ps -o rss= -p "$valid_pid" 2>/dev/null | awk '{print int($1/1024)"MB"}')
            cpu=$(ps -o pcpu= -p "$valid_pid" 2>/dev/null | awk '{print $1"%"}')
        fi
    fi
    
    # Get last log entry
    if [ -f "$log_file" ]; then
        last_log=$(tail -n 1 "$log_file" 2>/dev/null | cut -c1-100)
    fi
    
    if [ "$JSON_OUTPUT" = true ]; then
        local orphan_json="["
        for i in "${!orphans[@]}"; do
            IFS=':' read -r opid odir <<< "${orphans[$i]}"
            orphan_json+="{\"pid\": $opid, \"dir\": \"$odir\"}"
            if [ $i -lt $((${#orphans[@]} - 1)) ]; then
                orphan_json+=","
            fi
        done
        orphan_json+="]"
        
        cat << EOF
    {
        "name": "$display_name",
        "status": "$status",
        "pid": ${valid_pid:-null},
        "uptime": "$uptime",
        "memory": "$memory",
        "cpu": "$cpu",
        "working_dir": "$working_dir",
        "last_log": "$last_log",
        "log_file": "$log_file",
        "orphan_processes": $orphan_json
    }
EOF
    else
        printf "%-15s " "$display_name:"
        if [ "$status" = "running" ]; then
            printf "✅ RUNNING (PID: %s, Uptime: %s, Memory: %s, CPU: %s)\n" "$valid_pid" "$uptime" "$memory" "$cpu"
            printf "%-15s   Working Dir: %s\n" "" "$working_dir"
            if [ ! -z "$last_log" ]; then
                printf "%-15s   Last log: %s\n" "" "$last_log"
            fi
        else
            printf "❌ STOPPED\n"
        fi
        
        # Show orphan processes
        if [ ${#orphans[@]} -gt 0 ]; then
            printf "%-15s   ⚠️  Orphan processes found:\n" ""
            for orphan in "${orphans[@]}"; do
                IFS=':' read -r opid odir <<< "$orphan"
                printf "%-15s      PID %s in %s\n" "" "$opid" "$odir"
                if [ "$KILL_ORPHANS" = true ]; then
                    echo "Killing orphan process $opid..."
                    kill -TERM "$opid" 2>/dev/null || true
                fi
            done
        fi
    fi
}

if [ "$JSON_OUTPUT" = true ]; then
    echo "{"
    echo '  "timestamp": "'$(date -Iseconds)'",'
    echo '  "project_dir": "'$PROJECT_DIR'",'
    echo '  "workers": ['
    check_process "python.*etl_worker\.py" "ETL Worker" "$PROJECT_DIR/logs/etl_worker.log" "etl_worker"
    echo ","
    check_process "python.*rabbitmq_airflow_worker\.py" "Patient Worker" "$PROJECT_DIR/logs/patient_worker.log" "patient_worker"
    echo "  ]"
    echo "}"
else
    echo "=== Python Workers Health Check ==="
    echo "Timestamp: $(date)"
    echo "Project Dir: $PROJECT_DIR"
    echo ""
    check_process "python.*etl_worker\.py" "ETL Worker" "$PROJECT_DIR/logs/etl_worker.log" "etl_worker"
    check_process "python.*rabbitmq_airflow_worker\.py" "Patient Worker" "$PROJECT_DIR/logs/patient_worker.log" "patient_worker"
    echo ""
    echo "All Python processes:"
    ps aux | grep python | grep -v grep | while read line; do
        echo "  $line"
    done
    echo ""
    echo "Log files:"
    echo "  ETL Worker: $PROJECT_DIR/logs/etl_worker.log"
    echo "  Patient Worker: $PROJECT_DIR/logs/patient_worker.log"
    echo ""
    echo "Usage:"
    echo "  $0 --json          # JSON output"
    echo "  $0 --kill-orphans  # Kill orphan processes"
fi