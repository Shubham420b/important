#!/bin/bash
# ================================================================
# EMR Deployment Script - Log4j2 Version
# ================================================================
# Usage: ./deploy-to-emr.sh <environment> <cluster-id>
# Example: ./deploy-to-emr.sh qa j-XXXXXXXXXXXXX
# ================================================================

set -e  # Exit on error

# ================================================================
# CONFIGURATION
# ================================================================
ENVIRONMENT=${1:-qa}
CLUSTER_ID=${2:-""}
S3_BUCKET="s3://your-deployment-bucket"  # TODO: Update this
JAR_NAME="shastacloud-telemetry-datapipeline_2.12-0.1.0-SNAPSHOT.jar"
DEPS_JAR="shastacloud-telemetry-dependencies.jar"

# Log levels: DEBUG, INFO, WARN, ERROR
LOG_LEVEL=${LOG_LEVEL:-INFO}

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# ================================================================
# VALIDATION
# ================================================================
if [ -z "$CLUSTER_ID" ]; then
    echo -e "${RED}ERROR: Cluster ID is required${NC}"
    echo "Usage: $0 <environment> <cluster-id>"
    echo "Example: $0 qa j-XXXXXXXXXXXXX"
    exit 1
fi

echo -e "${GREEN}==================================================================${NC}"
echo -e "${GREEN}EMR Deployment - Log4j2 Configuration${NC}"
echo -e "${GREEN}==================================================================${NC}"
echo "Environment: $ENVIRONMENT"
echo "Cluster ID: $CLUSTER_ID"
echo "Log Level: $LOG_LEVEL"
echo "S3 Bucket: $S3_BUCKET"
echo ""

# ================================================================
# STEP 1: BUILD APPLICATION JAR
# ================================================================
echo -e "${YELLOW}[1/5] Building application JAR...${NC}"
sbt clean compile package

if [ $? -ne 0 ]; then
    echo -e "${RED}ERROR: Build failed${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Build successful${NC}"
echo ""

# ================================================================
# STEP 2: VERIFY LOG4J2.XML IS IN JAR
# ================================================================
echo -e "${YELLOW}[2/5] Verifying log4j2.xml in JAR...${NC}"
LOG4J2_CHECK=$(jar tf target/scala-2.12/$JAR_NAME | grep "log4j2.xml" || echo "")

if [ -z "$LOG4J2_CHECK" ]; then
    echo -e "${RED}ERROR: log4j2.xml not found in JAR!${NC}"
    echo "Make sure log4j2.xml is in src/main/resources/"
    exit 1
fi

echo -e "${GREEN}✓ log4j2.xml found in JAR${NC}"
echo ""

# ================================================================
# STEP 3: UPLOAD APPLICATION JAR TO S3
# ================================================================
echo -e "${YELLOW}[3/5] Uploading application JAR to S3...${NC}"
aws s3 cp target/scala-2.12/$JAR_NAME $S3_BUCKET/jars/$ENVIRONMENT/

if [ $? -ne 0 ]; then
    echo -e "${RED}ERROR: S3 upload failed${NC}"
    exit 1
fi

echo -e "${GREEN}✓ JAR uploaded: $S3_BUCKET/jars/$ENVIRONMENT/$JAR_NAME${NC}"
echo ""

# ================================================================
# STEP 4: SUBMIT EMR STEP
# ================================================================
echo -e "${YELLOW}[4/5] Submitting EMR step...${NC}"

STEP_NAME="TelemetryPipeline-$ENVIRONMENT-$(date +%Y%m%d-%H%M%S)"

STEP_ID=$(aws emr add-steps \
  --cluster-id $CLUSTER_ID \
  --steps Type=Spark,Name="$STEP_NAME",\
ActionOnFailure=CONTINUE,\
Args=[\
--deploy-mode,cluster,\
--class,shasta.telemetry.datapipeline.app.Main,\
--driver-memory,4g,\
--executor-memory,2g,\
--executor-cores,2,\
--num-executors,10,\
--conf,spark.yarn.appMasterEnv.PIPELINE_LOG_LEVEL=$LOG_LEVEL,\
--conf,spark.executorEnv.PIPELINE_LOG_LEVEL=$LOG_LEVEL,\
--conf,spark.yarn.appMasterEnv.DEPLOYMENT_ENV=$ENVIRONMENT,\
--conf,spark.executorEnv.DEPLOYMENT_ENV=$ENVIRONMENT,\
--conf,spark.dynamicAllocation.enabled=true,\
--conf,spark.dynamicAllocation.minExecutors=1,\
--conf,spark.dynamicAllocation.maxExecutors=20,\
--jars,$S3_BUCKET/dependencies/$DEPS_JAR,\
$S3_BUCKET/jars/$ENVIRONMENT/$JAR_NAME\
] \
  --region us-east-1 \
  --output text)

if [ $? -ne 0 ]; then
    echo -e "${RED}ERROR: Failed to submit EMR step${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Step submitted: $STEP_ID${NC}"
echo ""

# ================================================================
# STEP 5: MONITOR LOGS
# ================================================================
echo -e "${YELLOW}[5/5] Monitoring step status...${NC}"
echo ""
echo -e "${GREEN}Step submitted successfully!${NC}"
echo ""
echo "Step ID: $STEP_ID"
echo "Step Name: $STEP_NAME"
echo ""
echo "Monitor logs with:"
echo "  aws logs tail /aws/emr/$CLUSTER_ID/steps/$STEP_ID/stdout --follow"
echo "  aws logs tail /aws/emr/$CLUSTER_ID/steps/$STEP_ID/stderr --follow"
echo ""
echo "Check step status:"
echo "  aws emr describe-step --cluster-id $CLUSTER_ID --step-id $STEP_ID"
echo ""

# Optional: Auto-tail logs
read -p "Would you like to tail the logs now? (y/n) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo -e "${GREEN}Tailing stdout (Ctrl+C to exit)...${NC}"
    echo ""
    sleep 5  # Wait for logs to start appearing
    aws logs tail /aws/emr/$CLUSTER_ID/steps/$STEP_ID/stdout --follow
fi

echo -e "${GREEN}==================================================================${NC}"
echo -e "${GREEN}Deployment Complete!${NC}"
echo -e "${GREEN}==================================================================${NC}"
