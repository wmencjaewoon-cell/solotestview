#!/usr/bin/env python3
"""
Quick test to verify percentile calculation logic
"""

import math

def percentile_rank_old_method(values, value):
    """Replicate the old percentile calculation method"""
    # Filter valid values
    valid_values = [v for v in values if v is not None and
                   isinstance(v, (int, float)) and
                   not math.isnan(v) and not math.isinf(v)]

    if len(valid_values) == 0:
        return 0.5  # Old behavior

    # Sort the valid values
    sorted_values = sorted(valid_values)
    n = len(sorted_values)

    # Find the position of the value in the sorted list
    import bisect
    pos = bisect.bisect_left(sorted_values, value)

    # Calculate percentile rank: (number of values less than value) / (total - 1)
    if n <= 1:
        return 0.5
    else:
        # Adjust for 0-based indexing: pos values are less than value
        # So percentile = pos / (n - 1)
        percentile = pos / (n - 1)
        return max(0.0, min(1.0, percentile))  # Clamp to [0, 1]

def percentile_rank_new_method(values, value):
    """Test what I think the correct method should be"""
    # Filter valid values
    valid_values = [v for v in values if v is not None and
                   isinstance(v, (int, float)) and
                   not math.isnan(v) and not math.isinf(v)]

    if len(valid_values) == 0:
        return 0.0  # New behavior for missing data

    # Check if all valid values are identical
    if len(valid_values) > 0:
        first_valid = valid_values[0]
        all_identical = all(v == first_valid for v in valid_values)

        # If all valid values are identical and our value matches them
        if all_identical and value == first_valid:
            return 0.5  # Neutral rank for identical valid data

        # If all valid values are identical but our value is different
        if all_identical and value != first_valid:
            return 0.0  # Our value differs from the identical valid data

    # Sort the valid values
    sorted_values = sorted(valid_values)
    n = len(sorted_values)

    # Find the position of the value in the sorted list
    import bisect
    pos = bisect.bisect_left(sorted_values, value)

    # Calculate percentile rank: (number of values less than value) / total
    # This gives us the proportion of values less than the value
    if n == 0:
        return 0.0
    else:
        percentile = pos / n
        return max(0.0, min(1.0, percentile))  # Clamp to [0, 1]

# Test cases
print("Testing percentile calculation methods:")
print("=" * 50)

test_cases = [
    ([1.0, 2.0, 3.0, 4.0, 5.0], 3.0, 0.5),  # Middle of 5
    ([1.0, 2.0, 3.0], 2.0, 0.5),            # Middle of 3
    ([1.0, 3.0], 2.0, 0.5),                 # Middle of 2
    ([1.0, 2.0, 3.0, 4.0], 2.5, 0.5),       # Middle of 4
    ([1.0, 2.0], 1.5, 0.5),                 # Middle of 2
    ([1.0, 3.0], 1.0, 0.0),                 # Minimum
    ([1.0, 3.0], 3.0, 1.0),                 # Maximum
    ([1.0, 1.0, 1.0], 1.0, 0.5),            # All identical
]

for values, test_val, expected in test_cases:
    old_result = percentile_rank_old_method(values, test_val)
    new_result = percentile_rank_new_method(values, test_val)
    print(f"Values: {values}, test: {test_val}")
    print(f"  Old method: {old_result:.3f} (expected: {expected})")
    print(f"  New method: {new_result:.3f} (expected: {expected})")
    print()