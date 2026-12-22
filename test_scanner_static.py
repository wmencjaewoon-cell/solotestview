#!/usr/bin/env python3
"""
Direct test of ScannerManager static methods for scoring and ranking
"""

import sys
import os
import math
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from v1_backend_final import ScannerManager

def test_static_methods():
    """Test the static methods directly"""
    print("=== Testing ScannerManager Static Methods ===\n")

    # Test 1: _normalize_feature_percentile with missing data handling
    print("1. Testing _normalize_feature_percentile:")

    # Missing data cases
    assert ScannerManager._normalize_feature_percentile([1, 2, 3], None) == 0.0
    print("   ✓ None input returns 0.0")

    assert ScannerManager._normalize_feature_percentile([1, 2, 3], float('nan')) == 0.0
    print("   ✓ NaN input returns 0.0")

    assert ScannerManager._normalize_feature_percentile([1, 2, 3], float('inf')) == 0.0
    print("   ✓ Inf input returns 0.0")

    assert ScannerManager._normalize_feature_percentile([1, 2, 3], float('-inf')) == 0.0
    print("   ✓ -Inf input returns 0.0")

    # Identical valid data case
    assert ScannerManager._normalize_feature_percentile([5.0, 5.0, 5.0], 5.0) == 0.5
    print("   ✓ Identical valid data returns 0.5")

    # Identical valid data but different input
    assert ScannerManager._normalize_feature_percentile([5.0, 5.0, 5.0], 3.0) == 0.0
    print("   ✓ Identical valid data with different input returns 0.0")

    # No valid data in list
    assert ScannerManager._normalize_feature_percentile([None, float('nan')], 5.0) == 0.0
    print("   ✓ No valid data in list returns 0.0")

    # Normal cases
    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 1.0)
    assert result == 0.0, f"Expected 0.0, got {result}"
    print("   ✓ Minimum value returns 0.0")

    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 5.0)
    assert result == 1.0, f"Expected 1.0, got {result}"
    print("   ✓ Maximum value returns 1.0")

    result = ScannerManager._normalize_feature_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 3.0)
    assert abs(result - 0.5) < 1e-10, f"Expected 0.5, got {result}"
    print("   ✓ Middle value returns 0.5")

    # Test 2: _safe_divide
    print("\n2. Testing _safe_divide:")

    assert ScannerManager._safe_divide(10, 2) == 5.0
    print("   ✓ Normal division works")

    assert ScannerManager._safe_divide(10, 0) == 0.0
    print("   ✓ Division by zero returns 0.0")

    assert ScannerManager._safe_divide(10, 0.0) == 0.0
    print("   ✓ Division by zero float returns 0.0")

    # Note: _safe_divide only protects against division by zero
    # It does not check for infinite numerators or denominators
    result = ScannerManager._safe_divide(float('inf'), 2)
    expected = float('inf') / 2  # This should be inf
    assert result == expected, f"Expected {expected}, got {result}"
    print(f"   ✓ Division with inf numerator works: {result}")

    result = ScannerManager._safe_divide(10, float('inf'))
    expected = 10.0 / float('inf')  # This should be 0.0
    assert result == expected, f"Expected {expected}, got {result}"
    print(f"   ✓ Division with inf denominator works: {result}")

    # Test 3: _generate_reasons
    print("\n3. Testing _generate_reasons:")

    # Create a mock market manager for testing
    class MockMarketManager:
        def __init__(self):
            self.refresh_interval = 30
            self._markets = []
            self._lock = None
            self._running = False

    mock_market_manager = MockMarketManager()
    scanner = ScannerManager(mock_market_manager)

    # Test with normal values
    features = {
        "trade_value_24h": 1500.0,
        "volume_24h": 50.0,
        "change_1m": 1.5,
        "change_5m": 2.0,
        "spread": 0.008,
        "orderbook_imbalance": 0.3,
        "volatility": 0.04
    }

    normalized_features = {
        "trade_value_24h": 0.8,
        "volume_24h": 0.6,
        "change_1m": 0.7,
        "change_5m": 0.9,
        "spread": 0.2,  # Remember: spread is reversed (lower spread = higher score)
        "orderbook_imbalance": 0.7,
        "volatility": 0.3
    }

    reasons = scanner._generate_reasons(
        features=features,
        normalized_features=normalized_features,
        market="TEST-USDT"
    )
    print(f"   Generated reasons: {reasons}")
    assert isinstance(reasons, list)
    assert len(reasons) <= 5  # Should be limited to top 5
    print("   ✓ Reasons generation works and is limited to 5")

    # Test with missing data (None values in features)
    features_none = {
        "trade_value_24h": None,
        "volume_24h": 50.0,
        "change_1m": None,
        "change_5m": 2.0,
        "spread": 0.008,
        "orderbook_imbalance": None,
        "volatility": 0.04
    }

    reasons_none = scanner._generate_reasons(
        features=features_none,
        normalized_features=normalized_features,  # Use same normalized for simplicity
        market="TEST-USDT"
    )
    print(f"   Generated reasons with None values: {reasons_none}")
    assert isinstance(reasons_none, list)
    assert len(reasons_none) <= 5
    print("   ✓ Reasons generation handles None values in features")

    print("\n✅ All static method tests passed!")

if __name__ == "__main__":
    try:
        test_static_methods()
        print("\n🎉 SUCCESS: All ScannerManager tests passed!")
    except Exception as e:
        print(f"\n❌ FAILURE: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)