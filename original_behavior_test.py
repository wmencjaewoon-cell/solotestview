#!/usr/bin/env python3
"""
Test what the original _normalize_feature_percentile would have produced
"""

import sys
import os
import math
import bisect
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def original_normalize_feature_percentile(values, value):
    """Replicate the original _normalize_feature_percentile method"""
    if value is None or not isinstance(value, (int, float)) or \
       math.isnan(value) or math.isinf(value):
        return 0.5  # Neutral score for missing/invalid data

    # Filter out invalid values from the list
    valid_values = [v for v in values if v is not None and
                   isinstance(v, (int, float)) and
                   not math.isnan(v) and not math.isinf(v)]

    if len(valid_values) == 0:
        return 0.5  # No valid data, return neutral

    # Sort the valid values
    sorted_values = sorted(valid_values)
    n = len(sorted_values)

    # Find the position of the value in the sorted list
    # Using bisect to find insertion point
    pos = bisect.bisect_left(sorted_values, value)

    # Calculate percentile rank: (number of values less than value) / (total - 1)
    # This gives us a value in [0, 1] where 0 is minimum and 1 is maximum
    if n <= 1:
        return 0.5
    else:
        # Adjust for 0-based indexing: pos values are less than value
        # So percentile = pos / (n - 1)
        percentile = pos / (n - 1)
        return max(0.0, min(1.0, percentile))  # Clamp to [0, 1]

# Test the problematic case
print("Testing original implementation:")
print("=" * 40)

test_cases = [
    ([1.0, 3.0], 2.0, "2.0 in [1.0, 3.0]"),
    ([1.0, 2.0, 3.0], 2.0, "2.0 in [1.0, 2.0, 3.0]"),
    ([1.0, 2.0, 3.0, 4.0, 5.0], 3.0, "3.0 in [1.0, 2.0, 3.0, 4.0, 5.0]"),
    ([1.0, 1.0, 1.0], 1.0, "1.0 in [1.0, 1.0, 1.0]"),
]

for values, test_val, description in test_cases:
    result = original_normalize_feature_percentile(values, test_val)
    print(f"{description}: {result}")

print()
print("Testing missing data handling in original:")
print("-" * 40)
missing_tests = [
    ([1.0, 2.0, 3.0], None, "None in list"),
    ([1.0, 2.0, 3.0], float('nan'), "NaN in list"),
    ([1.0, 2.0, 3.0], float('inf'), "Inf in list"),
]

for values, test_val, description in missing_tests:
    result = original_normalize_feature_percentile(values, test_val)
    print(f"{description}: {result}")