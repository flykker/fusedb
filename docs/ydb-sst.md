# YDB tablet parts and FuseDB SSTs

YDB source revision `bc7bc2943d8fd853a94684e01e334e94daf5aabc`.

- The flat tablet executor uses immutable parts. `TPartWriter` writes sorted
  rows into pages and builds flat or B-tree indexes. `TLoader` loads the
  layout and index metadata before the executor accesses data pages.
  [Writer][writer] · [Loader][loader]
- Compaction runs as a system scan of a captured subset. On completion the
  executor replaces that subset, records leaving and introduced bundles in
  `TTablePartSwitch`, and attaches the switch to the tablet commit. The
  snapshot loader restores part switches and redo information together.
  [Scan][scan] · [Commit][commit] · [Boot snapshot][snapshot]
- The executor records created and deleted blobs in its GC delta. Collection
  is bounded by the confirmed snapshot and by outstanding commit and reader
  barriers. [GC barriers][gc]

FuseDB uses ordered BlobStorage blocks with a sparse index in each DataShard
manifest. A frozen memory table can be flushed while the owner continues to
append transactions. Publishing the manifest atomically switches the active
blocks and retains the journal tail after the captured position. Background
compaction merges immutable runs with the frozen memory table. The manifest
commit makes superseded blocks eligible for the existing VDisk GC.

[writer]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_part_writer.h#L191-L399
[loader]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_part_loader.cpp#L30-L97
[scan]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor.cpp#L5664-L5698
[commit]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor.cpp#L4194-L4374
[snapshot]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_boot_snap.h#L104-L134
[gc]: https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/tablet_flat/flat_executor_gclogic.cpp#L217-L268
