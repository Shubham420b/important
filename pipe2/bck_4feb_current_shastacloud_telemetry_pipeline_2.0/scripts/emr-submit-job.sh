#!/bin/bash
#
# Production-Grade EMR Job Submission Script
# 
# This script submits the Telemetry Pipeline job to EMR with proper logging configuration.
# It handles log4j2.xml configuration, Spark tuning, and error handling.
#

set -euo pipefail

# ============================================================================
# CONFIGURATION
# ============================================================================

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# EMR Configuration
EMR_CLUSTER_ID="${EMR_CLUSTER_ID:-}"
S3_BUCKET="${S3_BUCKET:-shastacloud-emr-artifacts}"
S3_PREFIX="${S3_PREFIX:-telemetry-pipeline}"
APP_JAR="${APP_JAR:-target/scala-2.12/shastacloud-telemetry-datapipeline_2.12-0.1.0-SNAPSHOT.jar}"
DEPENDENCIES_JAR="${DEPENDENCIES_JAR:-target/scala-2.12/shastacloud-telemetry-dependencies.jar}"
LOG4J2_CONFIG="${LOG4J2_CONFIG:-src/main/resources/log4j2.xml}"

# Spark Configuration - UPDATED FOR OOM FIX
# CRITICAL: These defaults were 8g/4g/10 but logs showed 3g being used!
# Always export these variables before running this script:
#   export SPARK_EXECUTOR_MEMORY=10g SPARK_DRIVER_MEMORY=6g NUM_EXECUTORS=8
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-10g}"  # INCREASED: 3g -> 10g (window functions + persist)
SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-4}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-6g}"       # INCREASED: 4g -> 6g (driver memory pressure)
NUM_EXECUTORS="${NUM_EXECUTORS:-8}"                    # REDUCED: 10 -> 8 (fewer but bigger executors)

# Application Configuration
DEPLOYMENT_ENV="${DEPLOYMENT_ENV:-production}"
PIPELINE_LOG_LEVEL="${PIPELINE_LOG_LEVEL:-DEBUG}"

# ============================================================================
# FUNCTIONS
# ============================================================================

log_info() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] [INFO] $*" >&2
}

log_error() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] [ERROR] $*" >&2
}

log_warn() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] [WARN] $*" >&2
}

die() {
    log_error "$*"
    exit 1
}

check_prerequisites() {
    log_info "Checking prerequisites..."
    
    command -v aws >/dev/null 2>&1 || die "AWS CLI not found. Please install it first."
    
    [[ -n "$EMR_CLUSTER_ID" ]] || die "EMR_CLUSTER_ID environment variable not set"
    
    [[ -f "$PROJECT_ROOT/$APP_JAR" ]] || die "Application JAR not found: $APP_JAR. Run 'sbt clean package'"
    
    [[ -f "$PROJECT_ROOT/$DEPENDENCIES_JAR" ]] || die "Dependencies JAR not found: $DEPENDENCIES_JAR. Run 'sbt assemblyPackageDependency'"
    
    [[ -f "$PROJECT_ROOT/$LOG4J2_CONFIG" ]] || die "log4j2.xml not found: $LOG4J2_CONFIG"
    
    aws emr describe-cluster --cluster-id "$EMR_CLUSTER_ID" >/dev/null 2>&1 || \
        die "Cannot access EMR cluster: $EMR_CLUSTER_ID"
    
    log_info "Prerequisites check passed"
}

upload_to_s3() {
    log_info "Uploading artifacts to S3..."
    
    local app_jar_name="$(basename "$APP_JAR")"
    local dep_jar_name="$(basename "$DEPENDENCIES_JAR")"
    local timestamp="$(date +'%Y%m%d_%H%M%S')"
    local s3_app_jar_path="s3://$S3_BUCKET/$S3_PREFIX/jars/$timestamp/$app_jar_name"
    local s3_dep_jar_path="s3://$S3_BUCKET/$S3_PREFIX/dependencies/$dep_jar_name"  # Dependencies don't change often
    local s3_log4j2_path="s3://$S3_BUCKET/$S3_PREFIX/config/$timestamp/log4j2.xml"
    
    aws s3 cp "$PROJECT_ROOT/$APP_JAR" "$s3_app_jar_path" || \
        die "Failed to upload application JAR to S3"
    
    aws s3 cp "$PROJECT_ROOT/$DEPENDENCIES_JAR" "$s3_dep_jar_path" || \
        die "Failed to upload dependencies JAR to S3"
    
    aws s3 cp "$PROJECT_ROOT/$LOG4J2_CONFIG" "$s3_log4j2_path" || \
        die "Failed to upload log4j2.xml to S3"
    
    log_info "Application JAR uploaded to: $s3_app_jar_path"
    log_info "Dependencies JAR uploaded to: $s3_dep_jar_path"
    log_info "log4j2.xml uploaded to: $s3_log4j2_path"
    
    # Export for use in submit_emr_step
    export S3_APP_JAR_PATH="$s3_app_jar_path"
    export S3_DEP_JAR_PATH="$s3_dep_jar_path"
    export S3_LOG4J2_PATH="$s3_log4j2_path"
}

submit_emr_step() {
    log_info "Submitting EMR step..."
    
    # CRITICAL: Use --files to distribute log4j2.xml to all executors
    # CRITICAL: Set log4j.configuration spark.driver.extraJavaOptions and spark.executor.extraJavaOptions
    # This ensures YOUR log4j2.xml is used instead of EMR's default /etc/spark/conf/log4j2.properties
    
    local step_name="Telemetry-Pipeline-$(date +'%Y%m%d-%H%M%S')"
    
    local spark_submit_args=(
        "--deploy-mode" "cluster"
        "--class" "shasta.telemetry.datapipeline.Main"
        "--master" "yarn"
        
        # ========================================================================
        # DEPENDENCIES JAR - Contains PostgreSQL, Kafka, Delta Lake, etc.
        # ========================================================================
        "--jars" "$S3_DEP_JAR_PATH"
        
        # ========================================================================
        # PRODUCTION-GRADE LOGGING CONFIGURATION
        # ========================================================================
        # This is the KEY to making your log4j2.xml work on EMR:
        # 1. --files downloads log4j2.xml to executor working directory
        # 2. -Dlog4j.configurationFile= tells Log4j2 where to find it
        # 3. Set for BOTH driver and executor JVMs (moved to extraJavaOptions below with GC tuning)
        # ========================================================================
        
        "--files" "$S3_LOG4J2_PATH#log4j2.xml"
        
        # NOTE: Logging config moved to spark.executor.extraJavaOptions and spark.driver.extraJavaOptions
        #       in PERFORMANCE TUNING section below (combined with GC tuning)
        
        # ========================================================================
        # RESOURCE CONFIGURATION - UPDATED FOR OOM FIX
        # ========================================================================
        
        "--executor-memory" "$SPARK_EXECUTOR_MEMORY"
        "--executor-cores" "$SPARK_EXECUTOR_CORES"
        "--driver-memory" "$SPARK_DRIVER_MEMORY"
        "--num-executors" "$NUM_EXECUTORS"
        
        # ========================================================================
        # PERFORMANCE TUNING - UPDATED FOR OOM FIX
        # ========================================================================
        
        # Memory overhead to prevent OOM kills (CRITICAL FIX)
        "--conf" "spark.executor.memoryOverhead=2g"
        "--conf" "spark.driver.memoryOverhead=1g"
        
        # Adaptive Query Execution
        "--conf" "spark.sql.adaptive.enabled=true"
        "--conf" "spark.sql.adaptive.coalescePartitions.enabled=true"
        "--conf" "spark.sql.adaptive.skewJoin.enabled=true"              # NEW: Handle skewed joins
        "--conf" "spark.sql.adaptive.skewJoin.skewedPartitionFactor=3"  # NEW: Detect 3x skew
        "--conf" "spark.sql.shuffle.partitions=80"                       # REDUCED: 200 -> 80 (less memory per partition)
        
        # Delta Lake optimizations
        "--conf" "spark.databricks.delta.optimizeWrite.enabled=true"
        "--conf" "spark.databricks.delta.autoCompact.enabled=true"
        
        # Memory management (UPDATED FOR OOM FIX)
        "--conf" "spark.memory.fraction=0.8"
        "--conf" "spark.memory.storageFraction=0.2"                      # REDUCED: 0.3 -> 0.2 (less cache, more execution)
        
        # GC tuning for large heaps (NEW for 10g executors)
        "--conf" "spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:MaxGCPauseMillis=200 -Dlog4j.configurationFile=log4j2.xml -DDEPLOYMENT_ENV=$DEPLOYMENT_ENV -DPIPELINE_LOG_LEVEL=$PIPELINE_LOG_LEVEL"
        "--conf" "spark.driver.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -Dlog4j.configurationFile=log4j2.xml -DDEPLOYMENT_ENV=$DEPLOYMENT_ENV -DPIPELINE_LOG_LEVEL=$PIPELINE_LOG_LEVEL"
        
        # Serialization
        "--conf" "spark.serializer=org.apache.spark.serializer.KryoSerializer"
        "--conf" "spark.kryoserializer.buffer.max=512m"
        
        # ========================================================================
        # MONITORING & DEBUGGING
        # ========================================================================
        
        "--conf" "spark.eventLog.enabled=true"
        "--conf" "spark.eventLog.dir=s3://$S3_BUCKET/$S3_PREFIX/spark-logs/"
        "--conf" "spark.ui.showConsoleProgress=false"
        
        # ========================================================================
        # APPLICATION JAR (your code only - thin JAR)
        # ========================================================================
        
        "$S3_APP_JAR_PATH"
    )
    
    log_info "Spark submit arguments:"
    printf '%s\n' "${spark_submit_args[@]}" | sed 's/^/  /'
    
    local step_id
    step_id=$(aws emr add-steps \
        --cluster-id "$EMR_CLUSTER_ID" \
        --steps \
        Type=Spark,Name="$step_name",ActionOnFailure=CONTINUE,Args=["${spark_submit_args[@]}"] \
        --query 'StepIds[0]' \
        --output text) || die "Failed to submit EMR step"
    
    log_info "EMR step submitted successfully: $step_id"
    log_info "Monitor step at: https://console.aws.amazon.com/emr/home?region=$(aws configure get region)#/clusters/$EMR_CLUSTER_ID/steps/$step_id"
    
    export STEP_ID="$step_id"
}

monitor_step() {
    log_info "Monitoring EMR step: $STEP_ID"
    
    local state=""
    local prev_state=""
    
    while true; do
        state=$(aws emr describe-step \
            --cluster-id "$EMR_CLUSTER_ID" \
            --step-id "$STEP_ID" \
            --query 'Step.Status.State' \
            --output text)
        
        if [[ "$state" != "$prev_state" ]]; then
            log_info "Step state: $state"
            prev_state="$state"
        fi
        
        case "$state" in
            COMPLETED)
                log_info "Step completed successfully!"
                return 0
                ;;
            FAILED|CANCELLED|INTERRUPTED)
                log_error "Step failed with state: $state"
                
                # Get failure details
                local failure_details
                failure_details=$(aws emr describe-step \
                    --cluster-id "$EMR_CLUSTER_ID" \
                    --step-id "$STEP_ID" \
                    --query 'Step.Status.FailureDetails' \
                    --output text)
                
                [[ -n "$failure_details" ]] && log_error "Failure details: $failure_details"
                
                return 1
                ;;
            PENDING|RUNNING)
                sleep 10
                ;;
            *)
                log_warn "Unknown state: $state"
                sleep 10
                ;;
        esac
    done
}

show_logs() {
    log_info "Fetching application logs..."
    
    # Get the step's log location
    local log_uri
    log_uri=$(aws emr describe-cluster \
        --cluster-id "$EMR_CLUSTER_ID" \
        --query 'Cluster.LogUri' \
        --output text)
    
    [[ -z "$log_uri" ]] && log_warn "No log URI found for cluster"
    
    log_info "Logs available at: ${log_uri}steps/$STEP_ID/"
    log_info "Driver logs: ${log_uri}steps/$STEP_ID/stdout.gz"
    log_info "Error logs: ${log_uri}steps/$STEP_ID/stderr.gz"
    
    # Optionally download and display recent logs
    if [[ "${SHOW_LOGS:-false}" == "true" ]]; then
        log_info "Downloading and displaying recent logs..."
        
        local temp_dir="/tmp/emr-logs-$$"
        mkdir -p "$temp_dir"
        
        aws s3 cp "${log_uri}steps/$STEP_ID/stdout.gz" "$temp_dir/" 2>/dev/null || true
        aws s3 cp "${log_uri}steps/$STEP_ID/stderr.gz" "$temp_dir/" 2>/dev/null || true
        
        if [[ -f "$temp_dir/stdout.gz" ]]; then
            log_info "--- STDOUT (last 50 lines) ---"
            gunzip -c "$temp_dir/stdout.gz" | tail -50
        fi
        
        if [[ -f "$temp_dir/stderr.gz" ]]; then
            log_info "--- STDERR (last 50 lines) ---"
            gunzip -c "$temp_dir/stderr.gz" | tail -50
        fi
        
        rm -rf "$temp_dir"
    fi
}

# ============================================================================
# MAIN
# ============================================================================

main() {
    log_info "Starting EMR job submission for Telemetry Pipeline"
    log_info "EMR Cluster: $EMR_CLUSTER_ID"
    log_info "Environment: $DEPLOYMENT_ENV"
    log_info "Log Level: $PIPELINE_LOG_LEVEL"
    
    check_prerequisites
    upload_to_s3
    submit_emr_step
    
    if [[ "${MONITOR_STEP:-true}" == "true" ]]; then
        monitor_step
        show_logs
    else
        log_info "Skipping step monitoring (MONITOR_STEP=false)"
        log_info "You can monitor manually at: https://console.aws.amazon.com/emr/"
    fi
    
    log_info "Job submission complete!"
}

# Run main function
main "$@"
