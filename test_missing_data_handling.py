#!/usr/bin/env python3
"""
Specific test for missing data handling in _normalize_feature_percentile method
"""

import sys
import os
import math
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Import the ScannerManager class
from v1_backend_final import ScannerManager

def test_normalize_feature_percentile():
    """Test the _normalize_feature_percentile method for missing data handling"""
    print("=== Testing _normalize_feature_percentile Missing Data Handling ===\n")

    # Test case 1: None input value should return 0.0
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], None)
    print(f"Test 1 - None input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 2: NaN input value should return 0.0
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], float('nan'))
    print(f"Test 2 - NaN input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 3: Inf input value should return 0.0
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], float('inf'))
    print(f"Test 3 - Inf input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 4: Negative inf input value should return 0.0
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], float('-inf'))
    print(f"Test 4 - Negative Inf input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 5: Non-numeric input should return 0.0
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0], "invalid")
    print(f"Test 5 - String input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 6: All valid data identical should return 0.5
    result = ScannerManager._normalize_feature_percentile([5.0, 5.0, 5.0], 5.0)
    print(f"Test 6 - Identical valid data: {result} (expected: 0.5)")
    assert result == 0.5, f"Expected 0.5, got {result}"
    print("✓ PASS\n")

    # Test case 7: All valid data identical but input different should return 0.0
    result = ScannerManager._normalize_feature_percentile([5.0, 5.0, 5.0], 3.0)
    print(f"Test 7 - Identical valid data, different input: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 8: No valid data in list should return 0.0
    result = ScannerManager._normalize_feature_percentile([None, float('nan'), float('inf')], 5.0)
    print(f"Test 8 - No valid data in list: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 9: Mixed valid/invalid data with valid input should work normally
    result = ScannerManager._normalize_feature_percentile([1.0, None, 3.0, float('nan'), 5.0], 3.0)
    # Valid values are [1.0, 3.0, 5.0], sorted: [1.0, 3.0, 5.0]
    # Position of 3.0 is 1 (0-indexed), so percentile = 1/(3-1) = 0.5
    print(f"Test 9 - Mixed data with median input: {result} (expected: 0.5)")
    assert abs(result - 0.5) < 1e-10, f"Expected 0.5, got {result}"
    print("✓ PASS\n")

    # Test case 10: Normal case - minimum value
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 1.0)
    # Valid values: [1.0, 2.0, 3.0, 4.0, 5.0], position of 1.0 is 0
    # Percentile = 0/(5-1) = 0.0
    print(f"Test 10 - Minimum value: {result} (expected: 0.0)")
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("✓ PASS\n")

    # Test case 11: Normal case - maximum value
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 5.0)
    # Valid values: [1.0, 2.0, 3.0, 4.0, 5.0], position of 5.0 is 4
    # Percentile = 4/(5-1) = 1.0
    print(f"Test 11 - Maximum value: {result} (expected: 1.0)")
    assert result == 1.0, f"Expected 1.0, got {result}"
    print("✓ PASS\n")

    # Test case 12: Normal case - middle value
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 3.0)
    # Valid values: [1.0, 2.0, 3.0, 4.0, 5.0], position of 3.0 is 2
    # Percentile = 2/(5-1) = 0.5
    print(f"Test 12 - Middle value: {result} (expected: 0.5)")
    assert abs(result - 0.5) < 1e-10, f"Expected 0.5, got {result}"
    print("✓ PASS\n")

    print("=== All tests passed! ===")

if __name__ == "__main__":
    try:
        test_normalize_feature_percentile()
        print("\n✅ SUCCESS: All missing data handling tests passed!")
    except AssertionError as e:
        print(f"\n❌ FAILURE: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        sys.exit(1)