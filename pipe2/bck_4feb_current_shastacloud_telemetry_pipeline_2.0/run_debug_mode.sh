#!/bin/bash

echo "================================================================================"
echo "RUNNING BatchDbWriter30Minute in DEBUG MODE"
echo "================================================================================"
echo ""
echo "This will:"
echo "  - Load ONLY 2 delta tables (linkstateStats + interfacesStats)"
echo "  - Process data for MAC: 885a23508134"
echo "  - Date: 2026-05-11, Hour: 11"
echo ""
echo "================================================================================"
echo ""

# Set environment variables if needed
export PIPELINE_MODE="batch"

# Clean and compile to ensure fresh build
echo "Step 1: Cleaning old compiled classes..."
sbt clean

echo ""
echo "Step 2: Compiling with debug mode enabled..."
sbt compile

echo ""
echo "Step 3: Running the application..."
echo "================================================================================"
echo ""

# Run the application
sbt "runMain shasta.telemetry.datapipeline.app.Main"

