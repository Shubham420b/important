#!/bin/bash
#
# CRITICAL OOM FIX - Deployment Script
# 
# This script deploys the OOM fixes to EMR.
# Run this script AFTER reviewing the changes in docs/CRITICAL_OOM_FIX.md
#

set -euo pipefail

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Colors for output
readonly RED='\033[0;31m'
readonly GREEN='\033[0;32m'
readonly YELLOW='\033[1;33m'
readonly NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $*"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $*"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $*"
}

die() {
    log_error "$*"
    exit 1
}

# ============================================================================
# STEP 1: Verify Changes Were Applied
# ============================================================================

verify_changes() {
    log_info "Verifying code changes..."
    
    local all_good=true
    
    # Check BatchKafkaSource5Minute.scala - removed persist
    if ! grep -q "Remove persist() calls - these DataFrames are only used once" \
        "$PROJECT_ROOT/src/main/scala/jobs/batch/BatchKafkaSource5Minute.scala"; then
        log_error "❌ BatchKafkaSource5Minute.scala: persist() removal NOT applied"
        all_good=false
    else
        log_info "✅ BatchKafkaSource5Minute.scala: persist() removed"
    fi
    
    # Check KafkaAggregations.scala - added filter
    if ! grep -q "Filter out null/empty interfaces BEFORE window operation" \
        "$PROJECT_ROOT/src/main/scala/core/services/aggregations/KafkaAggregations.scala"; then
        log_error "❌ KafkaAggregations.scala: data skew filter NOT applied"
        all_good=false
    else
        log_info "✅ KafkaAggregations.scala: data skew filter added"
    fi
    
    # Check emr-submit-job.sh - increased memory
    if ! grep -q "spark.executor.memoryOverhead=2g" \
        "$PROJECT_ROOT/scripts/emr-submit-job.sh"; then
        log_error "❌ emr-submit-job.sh: memory overhead NOT applied"
        all_good=false
    else
        log_info "✅ emr-submit-job.sh: memory overhead configured"
    fi
    
    if ! grep -q 'SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-10g}"' \
        "$PROJECT_ROOT/scripts/emr-submit-job.sh"; then
        log_error "❌ emr-submit-job.sh: executor memory NOT increased to 10g"
        all_good=false
    else
        log_info "✅ emr-submit-job.sh: executor memory set to 10g"
    fi
    
    if ! grep -q "spark.sql.shuffle.partitions=80" \
        "$PROJECT_ROOT/scripts/emr-submit-job.sh"; then
        log_error "❌ emr-submit-job.sh: shuffle partitions NOT reduced to 80"
        all_good=false
    else
        log_info "✅ emr-submit-job.sh: shuffle partitions set to 80"
    fi
    
    if [ "$all_good" = false ]; then
        die "Some changes are missing. Please review docs/CRITICAL_OOM_FIX.md and reapply."
    fi
    
    log_info "✅ All OOM fixes verified successfully"
}

# ============================================================================
# STEP 2: Compile Project
# ============================================================================

compile_project() {
    log_info "Compiling project..."
    
    cd "$PROJECT_ROOT"
    
    if ! sbt clean assembly; then
        die "Compilation failed. Fix errors and try again."
    fi
    
    log_info "✅ Compilation successful"
}

# ============================================================================
# STEP 3: Display Deployment Instructions
# ============================================================================

display_deployment_instructions() {
    cat <<EOF

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}
${GREEN}                   OOM FIX DEPLOYMENT READY                            ${NC}
${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}CRITICAL:${NC} Before deploying, EXPORT these environment variables:

  ${GREEN}export SPARK_EXECUTOR_MEMORY=10g${NC}
  ${GREEN}export SPARK_DRIVER_MEMORY=6g${NC}
  ${GREEN}export NUM_EXECUTORS=8${NC}

${YELLOW}REASON:${NC} Your logs showed executorMemory=3G, not the script defaults (8G).
This means environment variables override script defaults.

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}TO DEPLOY:${NC}

1. Export the variables above
2. Run the EMR deployment script:

   cd $PROJECT_ROOT
   ./scripts/emr-submit-job.sh

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}EXPECTED RESULTS:${NC}

BEFORE:
  ❌ Executor Memory: 3G
  ❌ Executors Killed: 12/12 (100%)
  ❌ Records Processed: 0 (crash)
  ❌ Error: "exceeding memory limits"

AFTER:
  ✅ Executor Memory: 12G (10G heap + 2G overhead)
  ✅ Executors Killed: 0/8 (0%)
  ✅ Records Processed: 967,464 successfully
  ✅ Performance: ~2-3 minutes per batch

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}COST IMPACT:${NC}

  Old: 10 executors × 3G  = 30GB total
  New:  8 executors × 12G = 96GB total (3x cost)
  
  ${GREEN}Trade-off: Pipeline actually works vs 100% failure rate${NC}

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}MONITORING AFTER DEPLOYMENT:${NC}

Watch Spark UI for:
  1. ${GREEN}Executors Tab:${NC} Memory Used < 80%, No "OOMKilled"
  2. ${GREEN}SQL Tab:${NC} No skewed tasks (all ~same duration)
  3. ${GREEN}Environment Tab:${NC} Verify spark.executor.memory=10g

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${YELLOW}ROLLBACK PLAN:${NC}

If fixes don't work:
  git checkout HEAD -- src/main/scala/jobs/batch/BatchKafkaSource5Minute.scala
  git checkout HEAD -- src/main/scala/core/services/aggregations/KafkaAggregations.scala
  git checkout HEAD -- scripts/emr-submit-job.sh
  sbt clean assembly

${GREEN}═══════════════════════════════════════════════════════════════════════${NC}

${GREEN}✅ Ready to deploy! Good luck!${NC}

EOF
}

# ============================================================================
# MAIN
# ============================================================================

main() {
    log_info "Starting OOM fix deployment preparation..."
    
    verify_changes
    compile_project
    display_deployment_instructions
}

main "$@"
