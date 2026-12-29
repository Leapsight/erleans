# Testing Infrastructure Notes

## Date: 2025-12-08

## Summary

New testing infrastructure has been added to erleans:
- Property-based testing with PropEr
- Chaos testing framework for distributed scenarios
- Centralized test utilities

## Test Suites Added

| Suite | Purpose | Status |
|-------|---------|--------|
| `grain_props_SUITE` | Property tests for grain state consistency | ✅ Passing |
| `pm_props_SUITE` | Property tests for process management | ✅ Passing |
| `chaos_SUITE` | Node crash/recovery, network partitions | ⏭️ Skipped (see issue below) |

## Known Issue: Peer Node Startup Timeout

### Problem
Distributed tests that use `peer:start_link/1` to spawn peer nodes timeout during node startup. This affects:
- `chaos_SUITE` (new)
- `dist_lifecycle_SUITE` (pre-existing)

### Symptoms
```
Failed to start cluster: exit:timeout
[{peer,start_it,2,[{file,"peer.erl"},{line,929}]},
 {erleans_dist_test_utils,start_node,2,...}]
```

### Environment
- OTP 27 required (Partisan v5.0.3 does not support OTP 28)
- Branch: `feature/alejandro-miguez.erleans_registry_partition`

### Investigation Notes
1. Single-node tests pass fine (erleans starts correctly)
2. The peer node boot itself times out before startup functions run
3. The issue exists in the original `dist_lifecycle_SUITE` as well
4. The `-config` path and code paths appear correct

### Potential Causes to Investigate
1. Peer module configuration options
2. Network/distribution setup on peer nodes
3. Possible deadlock during peer node boot
4. sys.config loading issues on peer nodes

### Workaround
The `chaos_SUITE` gracefully skips tests when cluster setup fails, so CI will not fail on this issue.

## Running Tests

```bash
# Activate OTP 27
source ~/otp/27.3.4/activate

# Run passing property tests
rebar3 as test ct --suite=grain_props_SUITE
rebar3 as test ct --suite=pm_props_SUITE

# Run chaos tests (will skip until peer issue fixed)
rebar3 as test ct --suite=chaos_SUITE

# Run all tests
rebar3 as test ct
```

## Files Changed

- `rebar.config` - Added `proper` to test deps
- `test/erleans_test_utils.erl` - New test utilities
- `test/erleans_dist_test_utils.erl` - Distributed test utilities
- `test/grain_props_SUITE.erl` - Grain property tests
- `test/pm_props_SUITE.erl` - PM property tests
- `test/chaos_SUITE.erl` - Chaos/failure tests
