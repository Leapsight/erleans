# CHANGELOG

---
## X.Y.Z (2025-08-12)
### CHANGES
- Register `erleans_registry_partition` as a Partisan broadcast handler on startup.
  Since Partisan 6, registrations did not reach other nodes unless the
  application listed it in `broadcast_mods`.
- Set `crdt_gc_interval` to 30000 ms by default. It was unset, so the registry
  kept every page it replaced. Use `undefined` to disable it.
- Format messages for trace spans only when the span is being recorded, and
  limit the text to about 1024 characters.
- Save the state of a grain before unregistering it on deactivation. A new
  activation could load the previous state, and then fail with
  `saved_etag_changed`. Casts sent to a grain while it saves are lost.
- Retry calls to a local grain that terminated before the request was sent.
- Allow `{error, Reason}` in the `deactivate/1` callback specification.
- Implement partitioned grain registry for horizontal scaling

  Refactor erleans_pm from single-server architecture to partitioned
  registry system using gproc_pool for consistent grain distribution
  across N partition workers, improving performance and scalability.

  **Core Changes:**
  - Split erleans_pm into router + partition architecture
  - Create erleans_registry_partition: individual CRDT partition workers
  - Create erleans_registry_sup: manages N partitions via gproc_pool
  - Convert erleans_pm to router using consistent hashing for grain distribution

  **Technical Implementation:**
  - Use gproc_pool hash strategy for deterministic grain-to-partition routing
  - Maintain same public API for backward compatibility
  - Preserve all CRDT synchronization and conflict resolution logic
  - Add configurable pm_partitions setting (default: 1, recommend: 4)

  **Configuration & Dependencies:**
  - Update startup order: erleans_config before erleans_registry_sup
  - Add pm_partitions config to test environments
  - Fix partisan peer service configuration in distributed tests
  - Integrate with erleans_config API instead of direct application:get_env

  **Testing & Validation:**
  - Add comprehensive registry_partition_SUITE for partition verification
  - Add partition_logic_test for gproc_pool behavior analysis
  - Fix dist_lifecycle_SUITE startup issues with partisan configuration
  - Preserve all existing test functionality through API compatibility

  **Benefits:**
  - Horizontal scaling: distribute grain load across multiple partitions
  - Improved concurrency: reduce contention on single registry server
  - Consistent routing: same grain always maps to same partition
  - Backward compatible: existing code works without changes