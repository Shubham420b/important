#!/bin/bash

echo "====================================================================="
echo "VERIFYING DEBUG MODE CONFIGURATION IN BatchDbWriter30Minute.scala"
echo "====================================================================="
echo ""

FILE="src/main/scala/jobs/batch/BatchDbWriter30Minute.scala"

echo "1. Checking if debugMode is enabled..."
if grep -q "val debugMode = true" "$FILE"; then
    echo "   ✓ debugMode = true (ENABLED)"
else
    echo "   ✗ debugMode = false or not found"
fi
echo ""

echo "2. Counting ACTIVE futures in the Map (should be 2)..."
ACTIVE_COUNT=$(sed -n '251,297p' "$FILE" | grep -c "\".*\" ->")
echo "   Active futures count: $ACTIVE_COUNT"
if [ "$ACTIVE_COUNT" -eq 2 ]; then
    echo "   ✓ CORRECT: Only 2 active futures"
else
    echo "   ✗ WRONG: Should be 2, found $ACTIVE_COUNT"
fi
echo ""

echo "3. Listing ACTIVE futures..."
sed -n '251,297p' "$FILE" | grep "\".*\" ->" | sed 's/.*"\(.*\)".*/   - \1/'
echo ""

echo "4. Counting COMMENTED futures (should be 12)..."
COMMENTED_COUNT=$(sed -n '299,470p' "$FILE" | grep -c "\".*\" ->")
echo "   Commented futures count: $COMMENTED_COUNT"
if [ "$COMMENTED_COUNT" -eq 12 ]; then
    echo "   ✓ CORRECT: 12 futures are commented out"
else
    echo "   ✗ WRONG: Should be 12, found $COMMENTED_COUNT"
fi
echo ""

echo "5. Checking comment block structure..."
if sed -n '299p' "$FILE" | grep -q "/\* COMMENTED OUT:"; then
    echo "   ✓ Comment block starts at line 299"
else
    echo "   ✗ Comment block start not found at expected location"
fi

if sed -n '465p' "$FILE" | grep -q "\*/"; then
    echo "   ✓ Comment block ends at line 465"
else
    echo "   ✗ Comment block end not found at expected location"
fi
echo ""

echo "6. Verifying Await.result calls (should only have 2 active)..."
AWAIT_ACTIVE=$(sed -n '475,490p' "$FILE" | grep -v "^[[:space:]]*\/\/" | grep -c "Await.result")
echo "   Active Await.result calls: $AWAIT_ACTIVE"
if [ "$AWAIT_ACTIVE" -eq 2 ]; then
    echo "   ✓ CORRECT: Only 2 active Await.result calls"
else
    echo "   ✗ WRONG: Should be 2, found $AWAIT_ACTIVE"
fi
echo ""

echo "====================================================================="
echo "SUMMARY"
echo "====================================================================="
if [ "$ACTIVE_COUNT" -eq 2 ] && [ "$COMMENTED_COUNT" -eq 12 ] && [ "$AWAIT_ACTIVE" -eq 2 ]; then
    echo "✓ ALL CHECKS PASSED - Debug mode is correctly configured!"
    echo ""
    echo "When you run the application, you should see:"
    echo "  - 'Fetching Delta tables in parallel >> total_tables: 2'"
    echo "  - Only linkstateStats and interfacesStats will be loaded"
    echo "  - Processing for MAC address: 885a23508134"
else
    echo "✗ SOME CHECKS FAILED - Review the output above"
fi
echo "====================================================================="

