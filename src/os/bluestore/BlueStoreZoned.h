// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OS_BLUESTORE_BLUESTOREZONED_H
#define CEPH_OS_BLUESTORE_BLUESTOREZONED_H

// BlueStore on zoned devices (HM-SMR, ZNS): class BlueStoreZoned, and what
// BlueStore.cc and BlueStoreZoned.cc share.
//
// BlueStore.h includes this file before class BlueStore, which has a
// BlueStoreZoned as a data member.  So nothing here can use a type that is
// nested in BlueStore.

#include <atomic>
#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/dynamic_bitset.hpp>

#include "include/ceph_assert.h"
#include "include/mempool.h"
#include "common/ceph_mutex.h"
#include "common/Thread.h"
#include "common/WorkQueue.h"
#include "common/hobject.h"
#include "kv/KeyValueDB.h"

#include "bluestore_types.h"
#include "BlueStore_fwd.h"

class BlueStore;
class BlueStoreRepairer;
class ZonedAllocator;
class ZonedFreelistManager;

// per-zone cleaner metadata: (zone, offset, object) -> ""
extern const std::string PREFIX_ZONED_CL_INFO;

// BlueStore on a zoned device: the state, and the larger pieces of code.
//
// This is not a layer under BlueStore.  The member functions are steps of
// BlueStore's own code paths (open, mkfs, fsck, the write path, clone,
// rename) that only a zoned device needs, plus the zone cleaner.  They work
// on BlueStore's own data through "bstore", so the class is a friend of
// BlueStore.  BlueStore calls them only when bdev->is_smr() is true.
class BlueStoreZoned {
  BlueStore *bstore;

  using Collection = bluestore::Collection;
  using CollectionRef = bluestore::CollectionRef;
  using BlobRef = bluestore::BlobRef;
  using OnodeRef = bluestore::OnodeRef;
  using Extent = bluestore::Extent;
  using TransContext = bluestore::TransContext;
  using OpSequencer = bluestore::OpSequencer;
  using WriteContext = bluestore::WriteContext;
  // the same type as BlueStore::mempool_dynamic_bitset
  using mempool_dynamic_bitset =
    boost::dynamic_bitset<uint64_t,
			  mempool::bluestore_fsck::pool_allocator<uint64_t>>;

  // the zone cleaner: its thread, and what only that thread runs
  struct CleanerThread : public Thread {
    BlueStoreZoned *zoned;
    explicit CleanerThread(BlueStoreZoned *z) : zoned(z) {}
    void *entry() override {
      zoned->cleaner_thread();
      return nullptr;
    }
  };
  CleanerThread zoned_cleaner_thread;
  ceph::mutex zoned_cleaner_lock = ceph::make_mutex("BlueStoreZoned::zoned_cleaner_lock");
  ceph::condition_variable zoned_cleaner_cond;
  bool zoned_cleaner_started = false;
  bool zoned_cleaner_stop = false;
  // Clients that wait for space, see wait_for_space().  Under
  // zoned_cleaner_lock.
  ceph::condition_variable zoned_space_cond;
  /// changes after each zone reset, and after each scan for a waiting client
  /// that found no zone to clean
  uint64_t zoned_space_seq = 0;
  bool zoned_space_found_nothing = false;  ///< the last change was such a scan
  bool zoned_space_wanted = false;         ///< a client waits for space
  /// the last client read or write, see note_client_io()
  std::atomic<ceph::mono_time> last_client_io = ceph::mono_clock::zero();

  /// why the cleaner cleans, which decides the zones it takes
  enum class clean_mode_t {
    floor,   ///< free space is at or below the floor
    waiter,  ///< a client waits for space: any zone worth cleaning (greedy)
    idle,    ///< the OSD is idle: only zones with little live data, and it
	     ///< stops when a client comes back
  };
  /// free space, in bytes, at the floor of the cleaner and at the top of its
  /// idle band; the band is empty unless idle > floor
  struct free_limits_t {
    double floor;
    double idle;
  };
  free_limits_t free_limits();
  /// tell the clients that wait for space; zoned_cleaner_lock is held
  void notify_space_waiters(bool found_nothing);
  /// how long until the OSD is idle, zero if it is idle now
  ceph::signedspan time_to_idle();
  void cleaner_thread();
  void clean_zone(
    uint64_t zone,
    ZonedAllocator *a,
    ZonedFreelistManager *f,
    clean_mode_t mode
    );
  /// Move what an object has in a zone to other zones.  0, or an error if
  /// the object was left where it is: -ENOSPC, -EIO.
  int clean_some(ghobject_t oid, uint32_t zone);

  /// zones that init_alloc() found reset on the device but not in the
  /// freelist; post_init_alloc() marks them empty in the freelist
  std::vector<uint64_t> interrupted_cleans;
  /// The rests of allocation units that a write cut off by a crash left
  /// unwritten, as device offset and length.  Found by init_alloc() and
  /// filled by post_init_alloc().
  std::vector<std::pair<uint64_t, uint64_t>> torn_tails;
  /// Zones where the freelist has data as written that the device does not
  /// have, counted by init_alloc().  Nothing can repair this, and the
  /// allocator cannot write to such a zone.
  uint64_t lost_write_zones = 0;

public:
  explicit BlueStoreZoned(BlueStore *bstore)
    : bstore(bstore), zoned_cleaner_thread(this) {}

  uint64_t zone_size = 0;              ///< size of a zone in bytes
  uint64_t first_sequential_zone = 0;  ///< first SMR zone that is sequential-only

  /// Held from the allocation of a write to its submit, so that the writes
  /// to a sequential zone reach the device in the order of their offsets.
  ceph::mutex atomic_alloc_and_submit_lock =
      ceph::make_mutex("BlueStoreZoned::atomic_alloc_and_submit_lock");

  int create_shared_alloc(uint64_t alloc_size);
  int init_alloc(std::map<uint64_t, uint64_t> *zone_adjustments);
  void post_init_alloc(const std::map<uint64_t, uint64_t>& zone_adjustments);
  /// how many zones the last init_alloc() found with committed data missing
  uint64_t get_lost_write_zones() const {
    return lost_write_zones;
  }
  /// mkfs: read the zone layout of the device and reset the zones (unless
  /// bluestore_assume_clean_zones is set)
  void mkfs_prepare();
  /// mkfs: give BlueFS the conventional region
  void mkfs_init_main_device(uint64_t reserved);
  void mkfs_super(KeyValueDB::Transaction& t);
  /// fsck: the state of the zone ref check.
  ///
  /// The check compares two sets of zone refs: the zone ref keys, and what
  /// the onodes say, which is the zones each onode has data in with the
  /// offset the onode has for the zone.  One set in memory costs
  /// about 240 bytes per pair, so the first pass keeps only a count and a
  /// sum of hashes per zone: a key adds to them, an onode subtracts from
  /// them.  A zone whose two sets are the same ends at zero.  Only the
  /// other zones are checked pair by pair, in a second pass over the onodes.
  struct fsck_zone_refs_t {
    struct sum_t {
      int64_t count = 0;
      uint64_t hash = 0;
    };
    std::vector<sum_t> sums;       ///< per zone: the keys minus the onodes
    std::set<uint32_t> bad_zones;  ///< the zones of the second pass
    /// second pass: the keys of the bad zones, zone -> object -> offsets
    std::map<uint32_t,
	     std::unordered_map<ghobject_t, std::vector<uint64_t>>> refs;
  };

  void fsck_note_blob(
    const bluestore_blob_t& blob,
    std::map<uint32_t, uint64_t>& zone_first_offsets);
  /// first pass: take the zones the onode has data in off the sums
  void fsck_note_refs(
    OnodeRef& o,
    const std::map<uint32_t, uint64_t>& zone_first_offsets,
    fsck_zone_refs_t *zone_refs);
  /// Find the zones that need the second pass, and load their keys.
  /// Returns false if there is none.
  bool fsck_load_bad_zones(fsck_zone_refs_t& zone_refs);
  /// second pass: check the onode against the keys of the bad zones
  void fsck_check_refs(
    OnodeRef& o,
    const std::map<uint32_t, uint64_t>& zone_first_offsets,
    fsck_zone_refs_t *zone_refs,
    BlueStoreRepairer *repairer,
    int64_t& errors);
  /// second pass: the keys that no onode has claimed
  void fsck_check_stray_refs(
    const fsck_zone_refs_t& zone_refs,
    BlueStoreRepairer* repairer,
    int64_t& errors);
  void fsck_load(
    bool shallow,
    bool repair,
    BlueStoreRepairer& repairer,
    fsck_zone_refs_t& zone_refs,
    int64_t& errors);
  void fsck_check_zones(
    mempool_dynamic_bitset& used_blocks,
    uint64_t alloc_size,
    BlueStoreRepairer* repairer,
    int64_t& errors);
  void txc_finalize_kv(TransContext *txc);
  void cleaner_start();
  void cleaner_stop();
  /// wake the cleaner now, not when its sleep ends
  void cleaner_wake();
  /// A client transaction took free space from free_before to free_after.
  /// Wake the cleaner if that took it under the floor, or into the idle
  /// band.
  void note_free_space(uint64_t free_before, uint64_t free_after);
  /// Called by a client with atomic_alloc_and_submit_lock held, before it
  /// allocates.  While less than bluestore_zoned_min_free_zones zones are
  /// free, release the lock and wait for the cleaner to reset a zone, or to
  /// find nothing to clean.  The lock is held again on return.
  void wait_for_space(
    std::unique_lock<ceph::mutex>& atomic_guard,
    ThreadPool::TPHandle *handle);
  /// A client reads or writes.  The cleaner cleans in idle mode only when
  /// this has not happened for bluestore_zoned_cleaner_idle_ms.
  void note_client_io() {
    last_client_io = ceph::mono_clock::now();
  }
  void gc_whole_units(
    OnodeRef& o,
    const interval_set<uint64_t>& extents,
    interval_set<uint64_t> *units);
  void do_write_small(
    CollectionRef& c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    uint64_t alloc_len,
    ceph::buffer::list& bl,
    WriteContext *wctx);
  void wctx_note_writes(
    TransContext *txc,
    OnodeRef& o,
    WriteContext *wctx);
  void wctx_drop_refs(
    TransContext *txc,
    OnodeRef& o,
    std::set<uint32_t>& zones_with_releases);
  void update_zone_refs(
    TransContext *txc, OnodeRef& o,
    const PExtentVector& allocated,
    const PExtentVector& released);
  void clone_range_refs(
    TransContext *txc,
    OnodeRef& newo,
    uint64_t dstoff, uint64_t length);
  void rename_refs(
    TransContext *txc,
    OnodeRef& oldo,
    OnodeRef& newo);
};

#ifdef HAVE_LIBZBD

void get_zone_offset_object_key(
  uint32_t zone,
  uint64_t offset,
  ghobject_t oid,
  std::string *key);

int get_key_zone_offset_object(
  const std::string& key,
  uint32_t *zone,
  uint64_t *offset,
  ghobject_t *oid);

#else // HAVE_LIBZBD

// Zoned devices need libzbd.  Without it no block device reports is_smr(),
// so the member functions of BlueStoreZoned are never called.  They are
// inline stubs here, and BlueStoreZoned.cc is not built.
#define BLUESTORE_ZONED_STUB \
  ceph_abort_msg("BlueStore was built without zoned (libzbd) support")

inline int BlueStoreZoned::create_shared_alloc(uint64_t alloc_size)
{
  BLUESTORE_ZONED_STUB;
}

inline int BlueStoreZoned::init_alloc(std::map<uint64_t, uint64_t> *zone_adjustments)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::post_init_alloc(const std::map<uint64_t, uint64_t>& zone_adjustments)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::mkfs_prepare()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::mkfs_init_main_device(uint64_t reserved)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::mkfs_super(KeyValueDB::Transaction& t)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_note_blob(
  const bluestore_blob_t& blob,
  std::map<uint32_t, uint64_t>& zone_first_offsets)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_note_refs(
  OnodeRef& o,
  const std::map<uint32_t, uint64_t>& zone_first_offsets,
  fsck_zone_refs_t *zone_refs)
{
  BLUESTORE_ZONED_STUB;
}

inline bool BlueStoreZoned::fsck_load_bad_zones(fsck_zone_refs_t& zone_refs)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_check_refs(
  OnodeRef& o,
  const std::map<uint32_t, uint64_t>& zone_first_offsets,
  fsck_zone_refs_t *zone_refs,
  BlueStoreRepairer *repairer,
  int64_t& errors)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_check_stray_refs(
  const fsck_zone_refs_t& zone_refs,
  BlueStoreRepairer* repairer,
  int64_t& errors)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_load(
  bool shallow,
  bool repair,
  BlueStoreRepairer& repairer,
  fsck_zone_refs_t& zone_refs,
  int64_t& errors)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::fsck_check_zones(
  mempool_dynamic_bitset& used_blocks,
  uint64_t alloc_size,
  BlueStoreRepairer* repairer,
  int64_t& errors)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::txc_finalize_kv(TransContext *txc)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::cleaner_start()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::cleaner_stop()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::cleaner_wake()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::note_free_space(
  uint64_t free_before,
  uint64_t free_after)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::wait_for_space(
  std::unique_lock<ceph::mutex>& atomic_guard,
  ThreadPool::TPHandle *handle)
{
  BLUESTORE_ZONED_STUB;
}

inline BlueStoreZoned::free_limits_t BlueStoreZoned::free_limits()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::notify_space_waiters(bool found_nothing)
{
  BLUESTORE_ZONED_STUB;
}

inline ceph::signedspan BlueStoreZoned::time_to_idle()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::cleaner_thread()
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::clean_zone(
  uint64_t zone,
  ZonedAllocator *a,
  ZonedFreelistManager *f,
  clean_mode_t mode
  )
{
  BLUESTORE_ZONED_STUB;
}

inline int BlueStoreZoned::clean_some(ghobject_t oid, uint32_t zone)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::gc_whole_units(
  OnodeRef& o,
  const interval_set<uint64_t>& extents,
  interval_set<uint64_t> *units)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::do_write_small(
  CollectionRef& c,
  OnodeRef& o,
  uint64_t offset, uint64_t length,
  uint64_t alloc_len,
  ceph::buffer::list& bl,
  WriteContext *wctx)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::wctx_note_writes(
  TransContext *txc,
  OnodeRef& o,
  WriteContext *wctx)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::wctx_drop_refs(
  TransContext *txc,
  OnodeRef& o,
  std::set<uint32_t>& zones_with_releases)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::update_zone_refs(TransContext *txc, OnodeRef& o,
				       const PExtentVector& allocated,
				       const PExtentVector& released)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::clone_range_refs(
  TransContext *txc,
  OnodeRef& newo,
  uint64_t dstoff, uint64_t length)
{
  BLUESTORE_ZONED_STUB;
}

inline void BlueStoreZoned::rename_refs(
  TransContext *txc,
  OnodeRef& oldo,
  OnodeRef& newo)
{
  BLUESTORE_ZONED_STUB;
}

#undef BLUESTORE_ZONED_STUB

#endif // HAVE_LIBZBD

#endif
