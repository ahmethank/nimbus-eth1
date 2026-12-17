# Nimbus
# Copyright (c) 2026 Status Research & Development GmbH
# Licensed under either of
#  * Apache License, version 2.0, ([LICENSE-APACHE](LICENSE-APACHE) or
#    http://www.apache.org/licenses/LICENSE-2.0)
#  * MIT license ([LICENSE-MIT](LICENSE-MIT) or
#    http://opensource.org/licenses/MIT)
# at your option. This file may not be copied, modified, or distributed
# except according to those terms.

{.used.}

import
  std/[os, sequtils, strutils],
  unittest2,
  results,
  tempfile,
  rocksdb,
  eth/common/hashes,
  ../../execution_chain/db/opts,
  ../../execution_chain/db/vertex_order_migration,
  ../../execution_chain/db/aristo/[
    aristo_blobify,
    aristo_compute,
    aristo_desc,
    aristo_fetch,
    aristo_merge,
    aristo_tx_frame,
    aristo_init/init_common,
    aristo_init/memory_only,
    aristo_init/rocks_db,
    aristo_init/rocks_db/rdb_desc,
  ],
  ../../execution_chain/db/core_db/backend/[aristo_rocksdb, rocksdb_desc]

template path(i: int, salt: byte): Hash32 =
  keccak256([byte(i shr 8), byte(i and 0xff), salt])

template account(i: int): AristoAccount =
  AristoAccount(nonce: uint64(i), balance: i.u256, codeHash: EMPTY_CODE_HASH)

const
  numAccounts = 300
  numSlots = 4

proc dbOpts(): DbOptions =
  DbOptions.init(
    maxOpenFiles = 64, writeBufferSize = 1024 * 1024, rowCacheSize = 0,
    blockCacheSize = 4 * 1024 * 1024, rdbVtxCacheSize = 1024 * 1024,
    rdbKeyCacheSize = 1024 * 1024, rdbBranchCacheSize = 1024 * 1024,
    maxSnapshots = 2, parallelStateRootComputation = false, threadSafeCaches = false)

proc openBase(dir: string, wipe, legacy: bool): RocksDbInstanceRef =
  let base = openInstance(dir, dbOpts(), wipe, [if legacy: LegacyVtxCF else: VtxCF])
    .expect("open")
  base.legacyVtxOrder = legacy
  base

proc openAristo(dir: string, wipe, legacy: bool): AristoDbRef =
  let db = rocksDbBackend(dbOpts(), openBase(dir, wipe, legacy))
  db.initInstance(
    2, false, threadSafeCaches = false,
    accLeavesLruSize = 16, stoLeavesLruSize = 16).expect("aristo db")
  db

proc buildState(db: AristoDbRef, n: int): AristoTxRef =
  let tx = db.txFrameBegin(db.txRef)
  for i in 0 ..< n:
    check tx.mergeAccount(path(i, 0), account(i), false).isOk()
    for j in 0 ..< numSlots:
      check tx.mergeSlot(path(i, 0), path(j, 1), u256(i * numSlots + j + 1)).isOk()
  tx

proc persistState(dir: string, n: int, blockNumber: uint64, wipe, legacy: bool) =
  let
    db = openAristo(dir, wipe, legacy)
    tx = db.buildState(n)
  discard tx.computeStateRoot().expect("root")
  tx.checkpoint(blockNumber, skipSnapshot = true)
  let batch = db.putBegFn()[]
  db.persist(batch, tx)
  check db.putEndFn(batch).isOk()
  db.close()

proc checkState(dir: string, n: int, legacy: bool) =
  let db = openAristo(dir, wipe = false, legacy)
  defer: db.close()
  check:
    db.txRef.computeStateRoot().expect("root") ==
      AristoDbRef.init().buildState(n).computeStateRoot().expect("root")
  for i in 0 ..< n:
    check db.txRef.fetchAccount(path(i, 0)).expect("account") == account(i)
    for j in 0 ..< numSlots:
      check db.txRef.fetchSlot(path(i, 0), path(j, 1)).expect("slot") == u256(i * numSlots + j + 1)

proc counts(dir: string): tuple[legacy, sorted: int] =
  let
    cfs = dir.columnFamilies().expect("cfs")
    base = openInstance(
      dir, dbOpts(), false, [LegacyVtxCF, VtxCF].filterIt($it in cfs)).expect("open")
  defer: base.close()
  for cf in [LegacyVtxCF, VtxCF]:
    if $cf in cfs:
      var n = 0
      for _, _ in base.db.getColFamily($cf).expect("cf").openIterator().expect("iterator").pairs():
        inc n
      if cf == LegacyVtxCF: result.legacy = n else: result.sorted = n

proc vertexOrder(dir: string): seq[RootedVertexID] =
  let base = openBase(dir, wipe = false, legacy = false)
  defer: base.close()
  for key, _ in base.db.getColFamily($VtxCF).expect("cf").openIterator().expect("iterator").pairs():
    if key.len > 0:
      result.add deblobify(key, RootedVertexID).expect("vertex key")

suite "Aristo vertex order migration":
  test "a legacy database is used as is and migrated on request":
    let dir = mkdtemp(prefix = "vtx_order_migration_", dir = getAppDir())
    defer:
      try: removeDir(dir) except CatchableError: discard

    persistState(dir, numAccounts, 1, wipe = true, legacy = true)
    checkState(dir, numAccounts, legacy = true)
    let before = dir.counts()
    check:
      before.legacy > 1000
      dir.columnFamilies().expect("cfs").filterIt(it.startsWith("AriVtx")) == @[$LegacyVtxCF]
      migrateVertexOrder(dir, dbOpts(), enabled = false).expect("migrate")
      dir.counts() == before

    var calls = 0
    proc running(): bool =
      inc calls
      calls <= 500
    check:
      not migrateVertexOrder(dir, dbOpts(), true, running, batchBytes = 512).expect("migrate")
      dir.counts().legacy > 0
      dir.counts().sorted > 0
      dir.counts().legacy + dir.counts().sorted == before.legacy
      migrateVertexOrder(
        dir, dbOpts(), false, batchBytes = 512, compactBytes = 4096).expect("migrate")
      dir.columnFamilies().expect("cfs").filterIt(it.startsWith("AriVtx")) == @[$VtxCF]
      dir.counts() == (0, before.legacy)

    let order = dir.vertexOrder()
    for i in 1 ..< order.len:
      let (a, b) = (order[i - 1], order[i])
      check:
        uint64(a.root) <= uint64(b.root)
        uint64(a.root) < uint64(b.root) or b.vid != b.root
        uint64(a.root) < uint64(b.root) or a.vid == a.root or uint64(a.vid) < uint64(b.vid)

    checkState(dir, numAccounts, legacy = false)
    persistState(dir, numAccounts + 1, 2, wipe = false, legacy = false)
    checkState(dir, numAccounts + 1, legacy = false)
