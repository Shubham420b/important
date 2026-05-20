#!/bin/bash

# ============================================================================
# Script: fix-unicode-to-ascii.sh
# Purpose: Replace all Unicode special characters with ASCII equivalents
# Author: DevOps Team
# Date: 2026-01-08
# ============================================================================

set -e

PROJECT_ROOT="/home/ubuntu/projects/shasta/release/release_3.5/current_shastacloud_telemetry_pipeline_2.0"
cd "$PROJECT_ROOT"

echo "=========================================="
echo " Unicode to ASCII Character Replacement"
echo "=========================================="
echo ""

# Backup marker
BACKUP_TAG="unicode-backup-$(date +%Y%m%d-%H%M%S)"
echo "[1/3] Creating git checkpoint: $BACKUP_TAG"
git add -A 2>/dev/null || true
git commit -m "Pre-Unicode-ASCII-fix checkpoint: $BACKUP_TAG" 2>/dev/null || echo "  (no changes to commit)"
echo ""

# Count total files before
TOTAL_SCALA_FILES=$(find src -name "*.scala" -type f | wc -l)
echo "[2/3] Found $TOTAL_SCALA_FILES Scala files to process"
echo ""

echo "[3/3] Applying replacements..."
echo "  >> Replacing ✓ with [OK]..."
find src -name "*.scala" -type f -exec sed -i 's/✓/[OK]/g' {} \;

echo "  >> Replacing ✗ with [FAIL]..."
find src -name "*.scala" -type f -exec sed -i 's/✗/[FAIL]/g' {} \;

echo "  >> Replacing → with >>..."
find src -name "*.scala" -type f -exec sed -i 's/→/>>/g' {} \;

echo "  >> Replacing ⚡ with [*]..."
find src -name "*.scala" -type f -exec sed -i 's/⚡/[*]/g' {} \;

echo "  >> Replacing 📊 with [#]..."
find src -name "*.scala" -type f -exec sed -i 's/📊/[#]/g' {} \;

echo "  >> Replacing 💾 with [+]..."
find src -name "*.scala" -type f -exec sed -i 's/💾/[+]/g' {} \;

echo "  >> Replacing 📡 with [@]..."
find src -name "*.scala" -type f -exec sed -i 's/📡/[@]/g' {} \;

echo "  >> Replacing ⏰ with [T]..."
find src -name "*.scala" -type f -exec sed -i 's/⏰/[T]/g' {} \;

echo "  >> Replacing ⚙️ with [!]..."
find src -name "*.scala" -type f -exec sed -i 's/⚙️/[!]/g' {} \;

echo "  >> Replacing 🗑️ with [-]..."
find src -name "*.scala" -type f -exec sed -i 's/🗑️/[-]/g' {} \;

echo "  >> Replacing ⚠️ with [WARN]..."
find src -name "*.scala" -type f -exec sed -i 's/⚠️/[WARN]/g' {} \;

echo ""
echo "=========================================="
echo " Replacement Summary"
echo "=========================================="

# Count changed files
CHANGED_FILES=$(git diff --name-only | wc -l)
echo "[OK] Files modified: $CHANGED_FILES"

# Show sample of changes
echo ""
echo "Sample changes (first 10 files):"
git diff --name-only | head -10 | sed 's/^/  - /'

echo ""
echo "=========================================="
echo " Verification"
echo "=========================================="

# Check for remaining Unicode
REMAINING_UNICODE=$(find src -name "*.scala" -type f -exec grep -l "[✓✗→⚡📊💾📡⏰⚙️🗑️⚠️]" {} \; 2>/dev/null | wc -l)

if [ "$REMAINING_UNICODE" -eq 0 ]; then
    echo "[OK] No Unicode characters detected"
else
    echo "[WARN] Found Unicode in $REMAINING_UNICODE files:"
    find src -name "*.scala" -type f -exec grep -l "[✓✗→⚡📊💾📡⏰⚙️🗑️⚠️]" {} \; | sed 's/^/  - /'
fi

echo ""
echo "=========================================="
echo " Next Steps"
echo "=========================================="
echo "1. Review changes: git diff"
echo "2. Test compilation: sbt compile"
echo "3. Commit changes: git commit -am 'Replace Unicode with ASCII characters'"
echo "4. Deploy and verify logs"
echo ""

