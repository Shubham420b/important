#!/bin/bash
# Migration script to replace SLF4J parameterized logging with safe wrappers
# This fixes the SLF4J overload ambiguity issue in Scala

echo "==================================================================="
echo "  SLF4J Parameterized Logging Migration Script"
echo "==================================================================="
echo ""
echo "This script will replace:"
echo "  log.logInfo(...)  -> log.logInfo(...)"
echo "  log.logDebug(...) -> log.logDebug(...)"
echo "  log.logWarn(...)  -> log.logWarn(...)"
echo "  log.logError(...) -> log.logError(...)"
echo ""
echo "Target: src/main/scala/**/*.scala files"
echo ""
read -p "Continue? (y/n) " -n 1 -r
echo ""
if [[ ! $REPLY =~ ^[Yy]$ ]]
then
    echo "Migration cancelled."
    exit 1
fi

echo ""
echo "Starting migration..."
echo ""

# Backup first
BACKUP_DIR="backup_logging_$(date +%Y%m%d_%H%M%S)"
echo "Creating backup in: $BACKUP_DIR"
mkdir -p "$BACKUP_DIR"
cp -r src/main/Slf4jLogger "$BACKUP_DIR/"

# Count files to process
TOTAL_FILES=$(find src/main/Slf4jLogger -name "*.scala" -type f | wc -l)
echo "Found $TOTAL_FILES Scala files to process"
echo ""

# Replace patterns
echo "Step 1: Replacing log.logInfo with log.logInfo..."
find src/main/Slf4jLogger -name "*.scala" -type f -exec sed -i 's/\.info(/\.logInfo(/g' {} +

echo "Step 2: Replacing log.logDebug with log.logDebug..."
find src/main/Slf4jLogger -name "*.scala" -type f -exec sed -i 's/\.debug(/\.logDebug(/g' {} +

echo "Step 3: Replacing log.logWarn with log.logWarn..."
find src/main/Slf4jLogger -name "*.scala" -type f -exec sed -i 's/\.warn(/\.logWarn(/g' {} +

echo "Step 4: Replacing log.logError with log.logError..."
find src/main/Slf4jLogger -name "*.scala" -type f -exec sed -i 's/\.error(/\.logError(/g' {} +

echo ""
echo "==================================================================="
echo "  Migration Complete!"
echo "==================================================================="
echo ""
echo "Summary:"
echo "  - Modified files: $TOTAL_FILES Scala files"
echo "  - Backup location: $BACKUP_DIR"
echo ""
echo "Next steps:"
echo "  1. Review changes: git diff"
echo "  2. Compile project: sbt compile"
echo "  3. Run tests: sbt test"
echo "  4. If issues occur, restore from: $BACKUP_DIR"
echo ""
echo "To restore backup:"
echo "  rm -rf src/main/scala"
echo "  cp -r $BACKUP_DIR/scala src/main/"
echo ""
