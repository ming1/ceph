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

// BlueStore on zoned devices (HM-SMR, ZNS).
//
// The member functions of BlueStoreZoned.  BlueStore calls them only when
// bdev->is_smr() is true.  They live here so that BlueStore.cc needs almost
// no "#ifdef HAVE_LIBZBD".  This file is built only with libzbd (WITH_ZBD).
// Without it no block device reports is_smr(), and BlueStoreZoned.h has
// inline stubs instead.

#include <thread>

#include "BlueStore.h"
#include "BlueStoreZoned.h"
#include "BlueStore_objects.h"
#include "BlueStore_inlines.h"
#include "BlueStore_components.h"
#include "bluestore_common.h"
#include "Allocator.h"
#include "FreelistManager.h"
#include "ZonedAllocator.h"
#include "ZonedFreelistManager.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/pretty_binary.h"
#include "include/intarith.h"
#include "xxHash/xxhash.h"

#define dout_context bstore->cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << "bluestore(" << bstore->path << ") "

using std::map;
using std::set;
using std::string;
using std::vector;
using ceph::bufferlist;
using ceph::encode;

int BlueStoreZoned::create_shared_alloc(uint64_t alloc_size)
{
  // The conventional region of a zoned device is randomly writable and
  // hosts BlueFS/metadata, so it must use a regular allocator -- never the
  // sequential-only "zoned" allocator (which would hand out the reserved
  // bdev label/superblock region at offset 0).
  std::string conventional_allocator_type = bstore->cct->_conf->bluestore_allocator;
  if (conventional_allocator_type == "zoned") {
    conventional_allocator_type = "hybrid";
  }
  Allocator *a = Allocator::create(
    bstore->cct, conventional_allocator_type,
    bstore->bdev->get_conventional_region_size(),
    alloc_size,
    zone_size, 0,
    "zoned_block");
  if (!a) {
    lderr(bstore->cct) << __func__ << " failed to create " << conventional_allocator_type
	       << " allocator" << dendl;
    delete bstore->alloc;
    return -EINVAL;
  }
  bstore->shared_alloc.set(a, alloc_size);
  return 0;
}

int BlueStoreZoned::init_alloc(std::map<uint64_t, uint64_t> *zone_adjustments)
{
  auto a = dynamic_cast<ZonedAllocator*>(bstore->alloc);
  ceph_assert(a);
  auto f = dynamic_cast<ZonedFreelistManager*>(bstore->fm);
  ceph_assert(f);
  vector<uint64_t> wp = bstore->bdev->get_zones();
  vector<zone_state_t> zones = f->get_zone_states(bstore->db);
  ceph_assert(wp.size() == zones.size());

  // A read-only open does not get to post_init_alloc().  Whatever it found
  // is found again here, from the state the device and the DB have now.
  interrupted_cleans.clear();
  torn_tails.clear();
  lost_write_zones = 0;

  // reconcile zone state
  auto num_zones = bstore->bdev->get_size() / zone_size;
  for (unsigned i = first_sequential_zone; i < num_zones; ++i) {
    ceph_assert(wp[i] >= i * zone_size);
    ceph_assert(wp[i] <= (i + 1) * zone_size); // pos might be at start of next zone
    uint64_t p = wp[i] - i * zone_size;
    if (uint64_t tail = p % bstore->min_alloc_size; tail) {
      if (p % bstore->bdev->get_block_size()) {
	// nothing can be written at such an offset, see is_valid_io()
	derr << __func__ << " zone 0x" << std::hex << i
	     << " device write pointer 0x" << p
	     << " is not a multiple of the block size 0x"
	     << bstore->bdev->get_block_size() << std::dec << dendl;
	return -EIO;
      }
      if (zones[i].write_pointer <= p - tail) {
	// A write that was cut off by a crash left the device write pointer
	// inside an allocation unit that the freelist knows nothing of.
	// Everything here works in whole allocation units: the allocator
	// hands them out from the write pointer on, and fsck counts the dead
	// bytes in them.  So the rest of this unit is given up: it is counted
	// as written here, and post_init_alloc() fills it on the device
	// before anything else is written to the zone.  A read-only open
	// does not get there, and does not write to the zone either.
	uint64_t pad = bstore->min_alloc_size - tail;
	dout(1) << __func__ << " zone 0x" << std::hex << i
		<< " device write pointer 0x" << p
		<< " is inside an allocation unit, will fill 0x" << pad
		<< " up to the next one" << std::dec << dendl;
	torn_tails.emplace_back(i * zone_size + p, pad);
	p += pad;
      }
      // else the freelist has this unit as written and the device has only
      // a part of it.  That is not a cut off write, data that was committed
      // is missing: p stays, and it is reported below.
    }
    if (zones[i].write_pointer > p &&
	p == 0 && zones[i].num_dead_bytes == zones[i].write_pointer) {
      // The cleaner resets the zone on the device first and records it in
      // the freelist second.  A crash in between leaves this: the zone is
      // empty on the device, and all the freelist still has for it is dead.
      // Finish the job, or the next write to the zone would go to the old
      // write pointer and fail.
      dout(1) << __func__ << " zone 0x" << std::hex << i
	      << " was reset on the device but not in the freelist (0x"
	      << zones[i].write_pointer << " dead bytes), marking it empty"
	      << std::dec << dendl;
      interrupted_cleans.push_back(i);
      zones[i].reset();
    } else if (zones[i].write_pointer > p) {
      derr << __func__ << " zone 0x" << std::hex << i
	   << " bluestore write pointer 0x" << zones[i].write_pointer
	   << " > device write pointer 0x" << p
	   << std::dec << ": committed data is missing on the device" << dendl;
      // The allocator would hand out space from the write pointer of the
      // freelist, where the device accepts no write.  A mount fails on this,
      // see BlueStore::_mount(); fsck opens the store and reports it.
      ++lost_write_zones;
    } else if (zones[i].write_pointer < p) {
      // this is "normal" in that it can happen after any crash (if we have a
      // write in flight but did not manage to commit the transaction)
      auto delta = p - zones[i].write_pointer;
      dout(1) << __func__ << " zone 0x" << std::hex << i
	       << " device write pointer 0x" << p
	       << " > bluestore pointer 0x" << zones[i].write_pointer
	       << ", advancing 0x" << delta << std::dec << dendl;
      // Key by the absolute device offset so _post_init_alloc's
      // FreelistManager::allocate() (which derives the zone from
      // offset / zone_size) updates *this* zone.  Keying by the zone-relative
      // write pointer would route every adjustment to zone 0.
      (*zone_adjustments)[i * zone_size + zones[i].write_pointer] = delta;
      zones[i].num_dead_bytes += delta;
      zones[i].write_pointer = p;
    }
  }

  // start with conventional zone "free" (bluefs may adjust this when it starts up)
  auto reserved = bstore->_get_ondisk_reserved();
  // for now we require a conventional zone
  ceph_assert(bstore->bdev->get_conventional_region_size());
  ceph_assert(bstore->shared_alloc.a != bstore->alloc);  // zoned allocator doesn't use conventional region
  bstore->shared_alloc.a->init_add_free(
    reserved,
    p2align(bstore->bdev->get_conventional_region_size(), bstore->min_alloc_size) - reserved);

  // init sequential zone based on the device's write pointers
  a->init_from_zone_pointers(std::move(zones));
  dout(1) << __func__
	  << " loaded zone pointers: "
	  << std::hex
	  << ", allocator type " << bstore->alloc->get_type()
	  << ", capacity 0x" << bstore->alloc->get_capacity()
	  << ", block size 0x" << bstore->alloc->get_block_size()
	  << ", free 0x" << bstore->alloc->get_free()
	  << ", fragmentation " << bstore->alloc->get_fragmentation()
	  << std::dec << dendl;

  return 0;
}

void BlueStoreZoned::post_init_alloc(const std::map<uint64_t, uint64_t>& zone_adjustments)
{
  int r = 0;
  auto f = dynamic_cast<ZonedFreelistManager*>(bstore->fm);
  ceph_assert(f);
  for (auto zone : interrupted_cleans) {
    f->mark_zone_to_clean_free(zone, bstore->db);
  }
  interrupted_cleans.clear();
  // Fill the allocation units that a cut off write left half written, see
  // init_alloc().  This comes before the freelist update below: after a
  // crash in between, the next mount finds the device write pointer on a
  // unit boundary and ahead of the freelist, which is the usual case.
  for (const auto& [offset, length] : torn_tails) {
    dout(1) << __func__ << " filling 0x" << std::hex << offset << "~" << length
	    << std::dec << " behind a cut off write" << dendl;
    bufferlist bl;
    bl.append_zero(length);
    r = bstore->bdev->write(offset, bl, false);
    if (r < 0) {
      derr << __func__ << " failed to fill 0x" << std::hex << offset << "~"
	   << length << std::dec << ": " << cpp_strerror(r) << dendl;
    }
    ceph_assert(r >= 0);
  }
  if (!torn_tails.empty()) {
    bstore->bdev->flush();
    torn_tails.clear();
  }
  if (zone_adjustments.empty()) {
    return;
  }
  dout(1) << __func__ << " adjusting freelist based on device write pointers" << dendl;
  KeyValueDB::Transaction t = bstore->db->get_transaction();
  for (auto& i : zone_adjustments) {
    // allocate AND release since this gap is now dead space
    // note that the offset is imprecise, but only need to select the zone
    f->allocate(i.first, i.second, t);
    f->release(i.first, i.second, t);
  }
  r = bstore->db->submit_transaction_sync(t);
  ceph_assert(r >= 0);
}

void BlueStoreZoned::mkfs_prepare()
{
  auto bdev = bstore->bdev;
  zone_size = bdev->get_zone_size();
  first_sequential_zone = bdev->get_conventional_region_size() / zone_size;
  if (bstore->cct->_conf.get_val<bool>("bluestore_assume_clean_zones")) {
    // The operator states that every zone is already empty, so the reset
    // (slow on large drives) is skipped.
    dout(1) << __func__ << " bluestore_assume_clean_zones is set,"
	    << " not resetting the zones" << dendl;
  } else {
    dout(1) << __func__ << " resetting all zones" << dendl;
    bdev->reset_all_zones();
    dout(1) << __func__ << " done resetting all zones" << dendl;
  }
}

void BlueStoreZoned::mkfs_init_main_device(uint64_t reserved)
{
  auto bdev = bstore->bdev;
  if (bstore->alloc != bstore->shared_alloc.a) {
    bstore->shared_alloc.a->init_add_free(
      reserved,
      p2align(bdev->get_conventional_region_size(),
	      bstore->min_alloc_size) - reserved);
  }
}

void BlueStoreZoned::mkfs_super(KeyValueDB::Transaction& t)
{
  {
    bufferlist bl;
    encode((uint64_t)zone_size, bl);
    t->set(PREFIX_SUPER, "zone_size", bl);
  }
  {
    bufferlist bl;
    encode((uint64_t)first_sequential_zone, bl);
    t->set(PREFIX_SUPER, "first_sequential_zone", bl);
  }
}

void BlueStoreZoned::fsck_note_blob(
  const bluestore_blob_t& blob,
  std::map<uint32_t, uint64_t>& zone_first_offsets)
{
  for (auto& e : blob.get_extents()) {
    if (e.is_valid()) {
      for_each_zone_in_range(
	e.offset, e.length, zone_size,
	[&](uint32_t zone, uint64_t offset) {
	  auto p = zone_first_offsets.find(zone);
	  if (p == zone_first_offsets.end() || p->second > offset) {
	    // FIXME: use iterator for guided insert?
	    zone_first_offsets[zone] = offset;
	  }
	});
    }
  }
}

// A zone ref key is (zone, offset, object).  This is where the object starts.
static constexpr size_t ZONE_REF_KEY_OBJECT_POS =
  sizeof(uint32_t) + sizeof(uint64_t);

// fsck: the hash of one zone ref.  "okey" is the object's part of the key.
static uint64_t fsck_zone_ref_hash(uint32_t zone, uint64_t offset,
				   std::string_view okey)
{
  return XXH64(okey.data(), okey.size(),
	       XXH64(&offset, sizeof(offset), zone));
}

void BlueStoreZoned::fsck_note_refs(
  OnodeRef& o,
  const std::map<uint32_t, uint64_t>& zone_first_offsets,
  fsck_zone_refs_t *zone_refs)
{
  if (!zone_first_offsets.empty()) {
    string key;
    get_zone_offset_object_key(0, 0, o->oid, &key);
    auto okey = std::string_view(key).substr(ZONE_REF_KEY_OBJECT_POS);
    for (auto& [zone, first_offset] : zone_first_offsets) {
      if (zone >= zone_refs->sums.size()) {
	// an extent past the end of the device: not an error of the zone refs
	continue;
      }
      auto& s = zone_refs->sums[zone];
      --s.count;
      auto q = o->onode.zone_offset_refs.find(zone);
      if (q == o->onode.zone_offset_refs.end()) {
	// data in a zone that the onode does not list
	zone_refs->bad_zones.insert(zone);
      } else {
	// the key has the offset that the onode has, not the first offset
	s.hash -= fsck_zone_ref_hash(zone, q->second, okey);
      }
    }
  }
  // The onode lists a zone it has no data in.  The sums cannot show this
  // if the zone has no key for the object either.
  for (auto& [zone, offset] : o->onode.zone_offset_refs) {
    if (!zone_first_offsets.count(zone)) {
      zone_refs->bad_zones.insert(zone);
    }
  }
}

bool BlueStoreZoned::fsck_load_bad_zones(fsck_zone_refs_t& zone_refs)
{
  for (uint32_t zone = 0; zone < zone_refs.sums.size(); ++zone) {
    auto& s = zone_refs.sums[zone];
    if (s.count || s.hash) {
      dout(10) << __func__ << " zone 0x" << std::hex << zone << std::dec
	       << " zone ref keys and objects differ, by " << s.count
	       << " in number" << dendl;
      zone_refs.bad_zones.insert(zone);
    }
  }
  if (zone_refs.bad_zones.empty()) {
    return false;
  }
  dout(1) << __func__ << " " << zone_refs.bad_zones.size()
	  << " zone(s) need the check of each zone ref" << dendl;

  auto it = bstore->db->get_iterator(PREFIX_ZONED_CL_INFO,
				     KeyValueDB::ITERATOR_NOCACHE);
  for (auto zone : zone_refs.bad_zones) {
    auto& refs = zone_refs.refs[zone];
    if (!it || zone >= zone_refs.sums.size()) {
      // no such zone: fsck_load() has reported its keys as invalid
      continue;
    }
    string zone_start;
    get_zone_offset_object_key(zone, 0, ghobject_t(), &zone_start);
    for (it->lower_bound(zone_start); it->valid(); it->next()) {
      uint32_t z = 0;
      uint64_t offset = 0;
      ghobject_t oid;
      string key = it->key();
      if (get_key_zone_offset_object(key, &z, &offset, &oid) < 0) {
	// fsck_load() has reported it
	continue;
      }
      if (z != zone) {
	break;
      }
      // in the order of the keys: lowest offset first
      refs[oid].push_back(offset);
    }
  }
  return true;
}

void BlueStoreZoned::fsck_check_refs(
  OnodeRef& o,
  const std::map<uint32_t, uint64_t>& zone_first_offsets,
  fsck_zone_refs_t *zone_refs,
  BlueStoreRepairer *repairer,
  int64_t& errors)
{
  const ghobject_t& oid = o->oid;
  auto& onode_refs = o->onode.zone_offset_refs;
  // repair: zone ref keys to add and to remove, and whether the onode's
  // own copy of its zone refs has changed
  std::vector<std::string> keys_to_add, keys_to_rm;
  bool onode_changed = false;
  size_t fixed = 0;

  for (auto& [zone, first_offset] : zone_first_offsets) {
    auto z = zone_refs->refs.find(zone);
    if (z == zone_refs->refs.end()) {
      // not a bad zone
      continue;
    }
    auto& refs = z->second;
    auto p = refs.find(oid);
    if (p != refs.end()) {
      // The object has one key in the zone, with the offset that its onode
      // has: that is the key a later release of the ref removes.  The
      // offset need not be the first offset of the object in the zone
      // (clone_range).
      auto& offsets = p->second;
      auto q = onode_refs.find(zone);
      uint64_t keep;
      bool keep_has_key = true;
      if (q == onode_refs.end()) {
	keep = offsets.front();
	derr << "fsck error: " << oid << " has a zone ref for zone 0x"
	     << std::hex << zone << " offset 0x" << keep << std::dec
	     << " but its onode does not list the zone" << dendl;
	++errors;
	if (repairer) {
	  onode_refs.emplace(zone, keep);
	  onode_changed = true;
	  ++fixed;
	}
      } else {
	keep = q->second;
	if (std::find(offsets.begin(), offsets.end(), keep) == offsets.end()) {
	  keep_has_key = false;
	  derr << "fsck error: " << oid << " has a zone ref for zone 0x"
	       << std::hex << zone << " offset 0x" << offsets.front()
	       << " but its onode has offset 0x" << keep << std::dec << dendl;
	  ++errors;
	  if (repairer) {
	    get_zone_offset_object_key(zone, keep, oid,
				       &keys_to_add.emplace_back());
	    ++fixed;
	  }
	}
      }
      // every other key of the object in this zone is one too many
      // (the first one is the error above, if the kept offset has no key)
      bool reported = !keep_has_key;
      for (auto offset : offsets) {
	if (offset == keep) {
	  continue;
	}
	if (!reported) {
	  derr << "fsck error: second zone ref in zone 0x" << std::hex << zone
	       << " offset 0x" << offset << std::dec << " for " << oid << dendl;
	  ++errors;
	}
	if (repairer) {
	  get_zone_offset_object_key(zone, offset, oid,
				     &keys_to_rm.emplace_back());
	  if (!reported) {
	    ++fixed;
	  }
	}
	reported = false;
      }
      refs.erase(p);
    } else {
      derr << "fsck error: " << oid << " references zone 0x" << std::hex << zone
	   << " but there is no zone ref" << std::dec << dendl;
      ++errors;
      if (repairer) {
	// Without the key the cleaner cannot find this object's data in the
	// zone.  Key it by the offset the onode has, if any: that is the
	// key a later release of the ref removes.
	auto q = onode_refs.find(zone);
	if (q == onode_refs.end()) {
	  q = onode_refs.emplace(zone, first_offset).first;
	  onode_changed = true;
	}
	get_zone_offset_object_key(zone, q->second, oid,
				   &keys_to_add.emplace_back());
	++fixed;
      }
    }
  }

  // The onode lists a zone it has no data in.  Just removing the key (as a
  // stray zone ref) is not enough: as long as the onode lists the zone, a
  // later write of this object into the zone adds no key.  Such a zone is
  // always a bad zone: fsck_note_refs() has seen to that.
  for (auto p = onode_refs.begin(); p != onode_refs.end(); ) {
    auto zone = p->first;
    if (zone_first_offsets.count(zone)) {
      ++p;
      continue;
    }
    derr << "fsck error: " << oid << " has a zone ref for zone 0x" << std::hex
	 << zone << " offset 0x" << p->second << std::dec
	 << " but references nothing there" << dendl;
    ++errors;
    if (auto z = zone_refs->refs.find(zone); z != zone_refs->refs.end()) {
      // this is the same damage; do not report the key again as stray
      auto& refs = z->second;
      auto q = refs.find(oid);
      if (q != refs.end()) {
	if (repairer) {
	  for (auto offset : q->second) {
	    get_zone_offset_object_key(zone, offset, oid,
				       &keys_to_rm.emplace_back());
	  }
	}
	refs.erase(q);
      }
    }
    if (repairer) {
      p = onode_refs.erase(p);
      onode_changed = true;
      ++fixed;
    } else {
      ++p;
    }
  }

  if (fixed) {
    repairer->fix_onode(
      bstore->db,
      [&](KeyValueDB::Transaction txn) {
	bufferlist v;
	for (auto& k : keys_to_add) {
	  txn->set(PREFIX_ZONED_CL_INFO, k, v);
	}
	for (auto& k : keys_to_rm) {
	  txn->rmkey(PREFIX_ZONED_CL_INFO, k);
	}
	if (onode_changed) {
	  bstore->_record_onode(o, txn);
	}
      },
      fixed);
  }
}

void BlueStoreZoned::fsck_check_stray_refs(
  const fsck_zone_refs_t& zone_refs,
  BlueStoreRepairer* repairer,
  int64_t& errors)
{
  // what is left has no object that references the zone
  for (auto& [zone, refs] : zone_refs.refs) {
    for (auto& [oid, offsets] : refs) {
      for (auto offset : offsets) {
	derr << "fsck error: stray zone ref 0x" << std::hex << zone
	     << " offset 0x" << offset << " -> " << std::dec << oid << dendl;
	++errors;
	if (repairer) {
	  string key;
	  get_zone_offset_object_key(zone, offset, oid, &key);
	  repairer->remove_key(bstore->db, PREFIX_ZONED_CL_INFO, key);
	}
      }
    }
  }
}

void BlueStoreZoned::fsck_load(
  bool shallow,
  bool repair,
  BlueStoreRepairer& repairer,
  fsck_zone_refs_t& zone_refs,
  int64_t& errors)
{
  KeyValueDB::Iterator it;
  auto a = dynamic_cast<ZonedAllocator*>(bstore->alloc);
  ceph_assert(a);
  auto f = dynamic_cast<ZonedFreelistManager*>(bstore->fm);
  ceph_assert(f);
  vector<uint64_t> wp = bstore->bdev->get_zones();
  vector<zone_state_t> zones = f->get_zone_states(bstore->db);
  ceph_assert(wp.size() == zones.size());
  auto num_zones = bstore->bdev->get_size() / zone_size;
  for (unsigned i = first_sequential_zone; i < num_zones; ++i) {
    uint64_t p = wp[i] == (i + 1) * zone_size ? zone_size : wp[i] % zone_size;
    // a write pointer inside an allocation unit that the freelist knows
    // nothing of counts as one at the end of the unit, as in init_alloc()
    if (uint64_t tail = p % bstore->min_alloc_size;
	tail && zones[i].write_pointer <= p - tail) {
      p += bstore->min_alloc_size - tail;
    }
    // what init_alloc() counts as lost: the freelist is ahead of the device,
    // and it is not the reset of a zone that the cleaner did not get to
    // record
    if (zones[i].write_pointer > p &&
	!(p == 0 && zones[i].num_dead_bytes == zones[i].write_pointer)) {
      derr << "fsck error: zone 0x" << std::hex << i
	   << " bluestore write pointer 0x" << zones[i].write_pointer
	   << " > device write pointer 0x" << p
	   << " (with only 0x" << zones[i].num_dead_bytes << " dead bytes)"
	   << std::dec << dendl;
      ++errors;
    }
  }

  if (!shallow) {
    // add the zone ref keys to the sums
    zone_refs.sums.resize(num_zones);
    it = bstore->db->get_iterator(PREFIX_ZONED_CL_INFO, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      for (it->lower_bound(string());
	   it->valid();
	   it->next()) {
	uint32_t zone = 0;
	uint64_t offset = 0;
	ghobject_t oid;
	string key = it->key();
	int r = get_key_zone_offset_object(key, &zone, &offset, &oid);
	if (r < 0 || zone >= num_zones) {
	  derr << "fsck error: invalid zone ref key " << pretty_binary_string(key)
	       << dendl;
	  if (repair) {
	    repairer.remove_key(bstore->db, PREFIX_ZONED_CL_INFO, key);
	  }
	  ++errors;
	  continue;
	}
	dout(30) << " zone ref 0x" << std::hex << zone << " offset 0x" << offset
		 << " -> " << std::dec << oid << dendl;
	auto& s = zone_refs.sums[zone];
	++s.count;
	s.hash += fsck_zone_ref_hash(
	  zone, offset, std::string_view(key).substr(ZONE_REF_KEY_OBJECT_POS));
      }
    }
  }
}

void BlueStoreZoned::fsck_check_zones(
  mempool_dynamic_bitset& used_blocks,
  uint64_t alloc_size,
  BlueStoreRepairer* repairer,
  int64_t& errors)
{
  // verify per-zone state
  //  - verify no allocations beyond write pointer
  //  - verify num_dead_bytes count (neither allocated nor
  //    free space past the write pointer)
  auto a = dynamic_cast<ZonedAllocator*>(bstore->alloc);
  auto f = dynamic_cast<ZonedFreelistManager*>(bstore->fm);
  ceph_assert(f);
  auto num_zones = bstore->bdev->get_size() / zone_size;

  // mark the free space past the write pointer
  for (uint32_t zone = first_sequential_zone; zone < num_zones; ++zone) {
    auto wp = a->get_write_pointer(zone);
    uint64_t offset = zone_size * zone + wp;
    uint64_t length = zone_size - wp;
    if (!length) {
      continue;
    }
    bool intersects = false;
    dout(10) << "  marking zone 0x" << std::hex << zone
	     << " region after wp 0x" << offset << "~" << length
	     << std::dec << dendl;
    apply_for_bitset_range(
      offset, length, alloc_size, used_blocks,
      [&](uint64_t pos, mempool_dynamic_bitset &bs) {
	if (bs.test(pos)) {
	  derr << "fsck error: zone 0x" << std::hex << zone
	       << " has used space at 0x" << pos * alloc_size
	       << " beyond write pointer 0x" << wp
	       << std::dec << dendl;
	  intersects = true;
	} else {
	  bs.set(pos);
	}
      }
      );
    if (intersects) {
      ++errors;
    }
  }

  used_blocks.flip();

  // skip conventional zones
  uint64_t pos = (first_sequential_zone * zone_size) / bstore->min_alloc_size - 1;
  pos = used_blocks.find_next(pos);

  uint64_t zone_dead = 0;
  for (uint32_t zone = first_sequential_zone;
       zone < num_zones;
       ++zone, zone_dead = 0) {
    while (pos != mempool_dynamic_bitset::npos &&
	   (pos * bstore->min_alloc_size) / zone_size == zone) {
      dout(40) << " zone 0x" << std::hex << zone
	       << " dead 0x" << (pos * bstore->min_alloc_size) << "~" << bstore->min_alloc_size
	       << std::dec << dendl;
      zone_dead += bstore->min_alloc_size;
      pos = used_blocks.find_next(pos);
    }
    dout(20) << " zone 0x" << std::hex << zone << " dead is 0x" << zone_dead
	     << std::dec << dendl;
    // cross-check dead bytes against zone state
    if (a->get_dead_bytes(zone) != zone_dead) {
      derr << "fsck error: zone 0x" << std::hex << zone << " has 0x" << zone_dead
	   << " dead bytes but freelist says 0x" << a->get_dead_bytes(zone)
	   << dendl;
      ++errors;
      if (repairer) {
	// The count from the onodes is the truth.  The allocator's count is
	// the one in the DB: a repair opens the DB read-write and has
	// already written out any write pointer adjustment.
	auto in_db = a->get_dead_bytes(zone);
	// the zone states are the freelist of a zoned device
	repairer->fix_freelist(
	  bstore->db,
	  [&](KeyValueDB::Transaction txn) {
	    f->adjust_num_dead_bytes(zone, in_db, zone_dead, txn);
	  });
      }
    }
  }
  used_blocks.flip();
}

void BlueStoreZoned::txc_finalize_kv(TransContext *txc)
{
  for (auto& i : txc->old_zone_offset_refs) {
    dout(20) << __func__ << " rm ref zone 0x" << std::hex << i.first.second
	     << " offset 0x" << i.second << std::dec
	     << " -> " << i.first.first->oid << dendl;
    string key;
    get_zone_offset_object_key(i.first.second, i.second, i.first.first->oid, &key);
    txc->t->rmkey(PREFIX_ZONED_CL_INFO, key);
  }
  for (auto& i : txc->new_zone_offset_refs) {
    // (zone, offset) -> oid
    dout(20) << __func__ << " add ref zone 0x" << std::hex << i.first.second
	     << " offset 0x" << i.second << std::dec
	     << " -> " << i.first.first->oid << dendl;
    string key;
    get_zone_offset_object_key(i.first.second, i.second, i.first.first->oid, &key);
    bufferlist v;
    txc->t->set(PREFIX_ZONED_CL_INFO, key, v);
  }
}

void BlueStoreZoned::cleaner_start()
{
  dout(10) << __func__ << dendl;
  zoned_cleaner_thread.create("bstore_zcleaner");
  // A client waits for space only while the cleaner runs, see
  // wait_for_space().  So it runs before mount returns.
  std::unique_lock l{zoned_cleaner_lock};
  while (!zoned_cleaner_started) {
    zoned_cleaner_cond.wait(l);
  }
}

void BlueStoreZoned::cleaner_stop()
{
  dout(10) << __func__ << dendl;
  {
    std::unique_lock l{zoned_cleaner_lock};
    while (!zoned_cleaner_started) {
      zoned_cleaner_cond.wait(l);
    }
    zoned_cleaner_stop = true;
    zoned_cleaner_cond.notify_all();
    zoned_space_cond.notify_all();
  }
  zoned_cleaner_thread.join();
  {
    std::lock_guard l{zoned_cleaner_lock};
    zoned_cleaner_stop = false;
    // A client that the stop woke up leaves it set, and the next cleaner
    // would clean greedily for nobody.
    zoned_space_wanted = false;
  }
  dout(10) << __func__ << " done" << dendl;
}

void BlueStoreZoned::cleaner_wake()
{
  dout(10) << __func__ << dendl;
  // Under the lock: the cleaner holds it from its free space check until it
  // sleeps, so the wakeup cannot fall between the two.
  std::lock_guard l{zoned_cleaner_lock};
  zoned_cleaner_cond.notify_all();
}

// The free space at the floor and at the top of the idle band, from their
// ratios of the sequential zones.
BlueStoreZoned::free_limits_t BlueStoreZoned::free_limits()
{
  auto& conf = bstore->cct->_conf;
  double seq_size =
    bstore->bdev->get_size() - bstore->bdev->get_conventional_region_size();
  return {conf->bluestore_zoned_cleaner_min_free_ratio * seq_size,
	  conf->bluestore_zoned_cleaner_idle_free_ratio * seq_size};
}

void BlueStoreZoned::note_free_space(uint64_t free_before, uint64_t free_after)
{
  // The cleaner checks free space when its sleep ends, and a fast device can
  // write what is left above the floor in that time.  So wake it when a
  // transaction took free space under the floor.  Not on every transaction
  // under the floor: a cleaner that finds no zone to clean has walked all
  // zones.  Likewise when a transaction took free space into the idle band,
  // where the cleaner looks for the OSD to be idle.
  auto [floor, idle] = free_limits();
  auto crossed = [&](double limit) {
    return free_before > limit && free_after <= limit;
  };
  if (crossed(floor) || (idle > floor && crossed(idle))) {
    cleaner_wake();
  }
}

// Clients leave the last zones to the cleaner, so that it always has room to
// move live data.  The waiting client holds no BlueStore lock, and has no
// transaction yet, so the cleaner can take the locks it needs and drain the
// sequencers.
void BlueStoreZoned::wait_for_space(
  std::unique_lock<ceph::mutex>& atomic_guard,
  ThreadPool::TPHandle *handle)
{
  auto low = [this] {
    return bstore->alloc->get_free() <
      zone_size * bstore->cct->_conf->bluestore_zoned_min_free_zones;
  };
  if (!low()) {
    return;
  }
  auto start = ceph::mono_clock::now();
  bool waited = false;
  // Free space is read again with the cleaner lock held: a zone reset is
  // either in it, or changes zoned_space_seq after the read.
  std::unique_lock l{zoned_cleaner_lock};
  auto running = [this] {
    return zoned_cleaner_started && !zoned_cleaner_stop;
  };
  while (running() && low()) {
    dout(10) << __func__ << " free 0x" << std::hex << bstore->alloc->get_free()
	     << std::dec << ", waiting for the cleaner" << dendl;
    waited = true;
    uint64_t seq = zoned_space_seq;
    atomic_guard.unlock();
    zoned_space_wanted = true;
    zoned_cleaner_cond.notify_all();
    if (handle) {
      handle->suspend_tp_timeout();
    }
    zoned_space_cond.wait(l, [&] {
      return zoned_space_seq != seq || !running();
    });
    if (handle) {
      handle->reset_tp_timeout();
    }
    bool found_nothing = zoned_space_found_nothing;
    l.unlock();
    atomic_guard.lock();
    if (found_nothing) {
      // Nothing to reclaim: the store is full.  Go ahead, the allocation
      // fails as it would without the wait.
      dout(10) << __func__ << " the cleaner found nothing to clean, free 0x"
	       << std::hex << bstore->alloc->get_free() << std::dec << dendl;
      break;
    }
    l.lock();
  }
  if (waited) {
    bstore->logger->tinc(l_bluestore_zoned_client_wait_lat,
			 ceph::mono_clock::now() - start);
  }
}

void BlueStoreZoned::notify_space_waiters(bool found_nothing)
{
  ++zoned_space_seq;
  zoned_space_found_nothing = found_nothing;
  zoned_space_wanted = false;  // a client that still needs space says so again
  zoned_space_cond.notify_all();
}

// The OSD is idle when no client transaction is in flight, and no client has
// read or written for bluestore_zoned_cleaner_idle_ms.  The transactions of
// the cleaner have no throttle cost, so they do not count.
ceph::signedspan BlueStoreZoned::time_to_idle()
{
  ceph::signedspan idle_time = std::chrono::milliseconds(
    bstore->cct->_conf->bluestore_zoned_cleaner_idle_ms);
  auto idle_from = last_client_io.load() + idle_time;
  auto now = ceph::mono_clock::now();
  if (now < idle_from) {
    return idle_from - now;
  }
  if (bstore->throttle.get_current() > 0) {
    return idle_time;
  }
  return ceph::signedspan::zero();
}

void BlueStoreZoned::cleaner_thread()
{
  dout(10) << __func__ << " start" << dendl;
  std::unique_lock l{zoned_cleaner_lock};
  ceph_assert(!zoned_cleaner_started);
  zoned_cleaner_started = true;
  zoned_cleaner_cond.notify_all();
  auto a = dynamic_cast<ZonedAllocator*>(bstore->alloc);
  ceph_assert(a);
  auto f = dynamic_cast<ZonedFreelistManager*>(bstore->fm);
  ceph_assert(f);
  auto& conf = bstore->cct->_conf;
  // Above the floor, which is checked first, and at or below the top of the
  // idle band.  A band top at or below the floor turns idle cleaning off.
  auto idle_band = [&] {
    auto [floor, idle] = free_limits();
    return idle > floor && a->get_free() <= idle;
  };
  // last_client_io and the dead bytes sequence number of the allocator when
  // an idle scan last found no zone.  A new scan cannot find one either
  // before clients read or write again, or more bytes in a zone are dead.
  std::pair empty_idle_scan{ceph::mono_time::max(), uint64_t(0)};
  while (true) {
    // Exit promptly on shutdown, even when there is always a zone to clean
    // (otherwise the loop below would keep cleaning and never observe the stop
    // request, hanging umount).
    if (zoned_cleaner_stop) {
      break;
    }

    // Only garbage-collect under space pressure.  Otherwise the cleaner would
    // relocate still-live data on a mostly-empty device (huge write
    // amplification that steals device bandwidth from client writes) instead
    // of using the abundant free space as over-provisioning.  A client that
    // waits for space is the most pressure there is: then any zone worth
    // cleaning is taken (greedy).
    int64_t zone_to_clean = -1;
    auto mode = zoned_space_wanted ? clean_mode_t::waiter : clean_mode_t::floor;
    if (mode == clean_mode_t::waiter || a->low_on_space()) {
      // thresholds to trigger cleaning
      // FIXME: fixed values, they should be options
      // score: bytes saved / bytes moved
      float min_score = mode == clean_mode_t::waiter ? 0 : .05;
      uint64_t min_saved = zone_size / 32;  // min bytes saved to consider cleaning
      zone_to_clean = a->pick_zone_to_clean(min_score, min_saved);
    } else if (idle_band()) {
      // Idle mode: clean while the OSD is idle, and only zones with a live
      // share u of at most r.  u <= r is dead/live >= (1-r)/r, so at most
      // r/(1-r) bytes are moved for each byte freed.
      mode = clean_mode_t::idle;
      std::pair seen{last_client_io.load(), a->get_dead_bytes_seq()};
      if (time_to_idle() == ceph::signedspan::zero() && seen != empty_idle_scan) {
	double r = conf->bluestore_zoned_cleaner_idle_max_live_ratio;
	zone_to_clean = a->pick_zone_to_clean((1 - r) / r, zone_size / 32);
	if (zone_to_clean < 0) {
	  empty_idle_scan = seen;
	}
      }
    }
    if (zone_to_clean < 0) {
      if (mode == clean_mode_t::waiter) {
	notify_space_waiters(true);
      }
      if (zoned_cleaner_stop) {
	break;
      }
      auto period = ceph::make_timespan(bstore->cct->_conf->bluestore_cleaner_sleep_interval);
      if (mode == clean_mode_t::idle) {
	// look again when the OSD can be idle, or, if it is, after the idle
	// time, for new clients that came and went
	auto wait = time_to_idle();
	if (wait == ceph::signedspan::zero()) {
	  wait = std::chrono::milliseconds(conf->bluestore_zoned_cleaner_idle_ms);
	}
	period = std::min(period, wait);
      }
      dout(20) << __func__ << " sleep for " << period << dendl;
      zoned_cleaner_cond.wait_for(l, period);
      dout(20) << __func__ << " wake" << dendl;
    } else {
      l.unlock();
      a->set_cleaning_zone(zone_to_clean);
      clean_zone(zone_to_clean, a, f, mode);
      a->clear_cleaning_zone(zone_to_clean);
      l.lock();
    }
  }
  dout(10) << __func__ << " finish" << dendl;
  zoned_cleaner_started = false;
}

void BlueStoreZoned::clean_zone(
  uint64_t zone,
  ZonedAllocator *a,
  ZonedFreelistManager *f,
  clean_mode_t mode
  )
{
  dout(10) << __func__ << " cleaning zone 0x" << std::hex << zone << std::dec << dendl;

  // Moving the live data needs space in other zones, and nothing is kept
  // back for the cleaner.  A zone that is left half moved has cost space and
  // given none, so a zone is only started when its live data fits twice.
  // That is the margin clean_some() asks for per object, so the check there
  // does not stop a zone that passed here.  It is still an estimate: writes
  // of clients can take the space in between, and an object can need more
  // than it has in the zone.
  if (uint64_t live = a->get_live_bytes(zone);
      live > 0 && !a->can_allocate(2 * live, bstore->min_alloc_size)) {
    dout(1) << __func__ << " zone 0x" << std::hex << zone << " has 0x" << live
	    << " live bytes and there is no space to move them" << std::dec
	    << dendl;
    a->mark_zone_no_space(zone);
    return;
  }
  bool no_space = false;

  KeyValueDB::Iterator it = bstore->db->get_iterator(PREFIX_ZONED_CL_INFO);
  std::string zone_start;
  get_zone_offset_object_key(zone, 0, ghobject_t(), &zone_start);
  for (it->lower_bound(zone_start); it->valid(); it->next()) {
    uint32_t z;
    uint64_t offset;
    ghobject_t oid;
    string k = it->key();
    int r = get_key_zone_offset_object(k, &z, &offset, &oid);
    if (r < 0) {
      derr << __func__ << " failed to decode zone ref " << pretty_binary_string(k)
	   << dendl;
      continue;
    }
    if (zone != z) {
      dout(10) << __func__ << " reached end of zone refs" << dendl;
      break;
    }
    if (mode == clean_mode_t::idle &&
	time_to_idle() > ceph::signedspan::zero()) {
      // A client came back.  The zone is left as it is, to be picked again
      // later.  What was moved is drained, as on the other ways out: umount
      // drains before it stops the cleaner, and then stops the kv thread.
      dout(10) << __func__ << " the OSD is not idle, stop cleaning zone 0x"
	       << std::hex << zone << std::dec << dendl;
      bstore->logger->inc(l_bluestore_zoned_cleaner_idle_stopped);
      bstore->_osr_drain_all();
      return;
    }
    dout(10) << __func__ << " zone 0x" << std::hex << zone << " offset 0x" << offset
	     << std::dec << " " << oid << dendl;
    if (clean_some(oid, zone) == -ENOSPC) {
      // the rest would not fit either, or would only use up what is left
      no_space = true;
      break;
    }
  }

  // The relocations above are asynchronous transactions.  Drain them before
  // looking at the live bytes, and before the zone is blown away.
  bstore->_osr_drain_all();

  // The drain waits until the transactions have left their sequencers.  The
  // extents a transaction freed go back to the allocator, which raises the
  // dead bytes of the zone, a moment after that.  So when all was moved,
  // wait a little for the last release: otherwise a waiting client could be
  // told that there is nothing to clean while this zone is about to be empty.
  uint64_t live = a->get_live_bytes(zone);
  for (int ms = 0; live > 0 && !no_space && ms < 100; ++ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    live = a->get_live_bytes(zone);
  }

  // Live bytes now are either data that could not be moved (e.g. live data
  // with no reachable zone ref), or, rarely, a release that is still not
  // counted.
  //
  // Both get the mark, so that the cleaner does not pick the same zone for
  // ever.  A zone that was emptied is picked again once its last release is
  // counted, see ZonedAllocator::pick_zone_to_clean(), and is reset then.
  if (live > 0) {
    dout(10) << __func__ << " zone 0x" << std::hex << zone << " still has 0x"
	     << live << " live bytes" << std::dec << dendl;
    if (no_space) {
      a->mark_zone_no_space(zone);
    } else {
      a->mark_zone_non_cleanable(zone);
    }
    return;
  }

  // reset the device zone
  dout(10) << __func__ << " resetting zone 0x" << std::hex << zone << std::dec << dendl;
  bstore->bdev->reset_zone(zone);

  // record that we can now write there
  f->mark_zone_to_clean_free(zone, bstore->db);
  bstore->bdev->flush();

  // then allow ourselves to start allocating there; counted first, so that
  // the count is up when statfs shows the space
  dout(10) << __func__ << " done cleaning zone 0x" << std::hex << zone << std::dec
	   << dendl;
  bstore->logger->inc(mode == clean_mode_t::idle ?
		      l_bluestore_zoned_cleaner_idle_zones :
		      l_bluestore_zoned_cleaner_floor_zones);
  a->reset_zone(zone);
  std::lock_guard l{zoned_cleaner_lock};
  notify_space_waiters(false);
}

int BlueStoreZoned::clean_some(ghobject_t oid, uint32_t zone)
{
  dout(10) << __func__ << " " << oid << " from zone 0x" << std::hex << zone << std::dec
	   << dendl;

  // serialize io dispatch vs other transactions
  std::lock_guard l(atomic_alloc_and_submit_lock);

  // Every transaction of a zoned store runs under the lock above, also one
  // that splits, merges or removes a collection.  So the collection is looked
  // up with the lock held: a lookup before it could return the collection
  // the object was in before a split or a merge.
  CollectionRef cref = bstore->_get_collection_by_oid(oid);
  if (!cref) {
    dout(10) << __func__ << " can't find collection for " << oid << dendl;
    return 0;
  }
  Collection *c = cref.get();
  std::unique_lock l2(c->lock);

  auto o = c->get_onode(oid, false);
  if (!o) {
    dout(10) << __func__ << " can't find " << oid << dendl;
    return 0;
  }

  o->extent_map.fault_range(bstore->db, 0, BlueStore::OBJECT_MAX_SIZE);
  _dump_onode<30>(bstore->cct, *o);

  // NOTE: This is a naive rewrite strategy.  If any blobs are
  // shared, they will be duplicated for each object that references
  // them.  That means any cloned/snapshotted objects will explode
  // their utilization.  This won't matter for RGW workloads, but
  // for RBD and CephFS it is completely unacceptable, and it's
  // entirely reasonable to have "archival" data workloads on SMR
  // for CephFS and (possibly/probably) RBD.
  //
  // At some point we need to replace this with something more
  // sophisticated that ensures that a shared blob gets moved once
  // and all referencing objects get updated to point to the new
  // location.

  map<uint32_t, uint32_t> to_move;
  for (auto& e : o->extent_map.extent_map) {
    bool touches_zone = false;
    for (auto& be : e.blob->get_blob().get_extents()) {
      if (be.is_valid()) {
	for_each_zone_in_range(
	  be.offset, be.length, zone_size,
	  [&](uint32_t z, uint64_t) {
	    if (z == zone) {
	      touches_zone = true;
	    }
	  });
	if (touches_zone) {
	  break;
	}
      }
    }
    if (touches_zone) {
      to_move[e.logical_offset] = e.length;
    }
  }
  if (to_move.empty()) {
    dout(10) << __func__ << " no references to zone 0x" << std::hex << zone
	     << std::dec << " from " << oid << dendl;
    return 0;
  }

  dout(10) << __func__ << " rewriting object extents 0x" << std::hex << to_move
	   << std::dec << dendl;

  // Everything that can fail comes before the transaction is created: a
  // transaction that is given up half way stays in its sequencer, and the
  // writes it did have changed the onode in memory.  An object that is left
  // where it is keeps its zone from being reset, see clean_zone().
  //
  // Space first, as nothing is kept back for the cleaner, and it runs when
  // space is low.  A write rewrites whole allocation units.  Twice the
  // data: garbage collection of compressed blobs can rewrite more than what
  // is written here.
  const uint64_t au = bstore->min_alloc_size;
  uint64_t need = 0;
  for (auto& [offset, length] : to_move) {
    need += p2roundup<uint64_t>(offset + length, au) - p2align<uint64_t>(offset, au);
  }
  auto a = dynamic_cast<ZonedAllocator*>(bstore->alloc);
  ceph_assert(a);
  if (!a->can_allocate(2 * need, au)) {
    dout(1) << __func__ << " " << oid << " no space to move 0x" << std::hex
	    << need << " bytes out of zone 0x" << zone << std::dec << dendl;
    return -ENOSPC;
  }
  std::map<uint32_t, bufferlist> data;
  for (auto& [offset, length] : to_move) {
    int r = bstore->_do_read(c, o, offset, length, data[offset], 0);
    if (r >= 0 && bstore->_debug_data_eio(oid)) {
      r = -EIO;
    }
    if (r != (int)length) {
      derr << __func__ << " " << oid << " read 0x" << std::hex << offset << "~"
	   << length << std::dec << " returned " << r
	   << ", leaving the object in zone 0x" << std::hex << zone << std::dec
	   << dendl;
      return -EIO;
    }
  }

  OpSequencer *osr = c->osr.get();
  TransContext *txc = bstore->_txc_create(c, osr, nullptr);

  spg_t pgid;
  if (c->cid.is_pg(&pgid)) {
    txc->osd_pool_id = pgid.pool();
  }

  uint64_t moved = 0;
  for (auto& [offset, length] : to_move) {
    int r = bstore->_do_write(txc, cref, o, offset, length, data[offset], 0);
    ceph_assert(r >= 0);
    moved += length;
  }
  bstore->logger->inc(l_bluestore_zoned_cleaner_moved_bytes, moved);
  txc->write_onode(o);

  bstore->_txc_write_nodes(txc, txc->t);
  bstore->_txc_finalize_kv(txc, txc->t);
  bstore->_txc_state_proc(txc);
  return 0;
}

void BlueStoreZoned::gc_whole_units(
  OnodeRef& o,
  const interval_set<uint64_t>& extents,
  interval_set<uint64_t> *units)
{
  // Garbage collection reads a range of an object and writes it again, one
  // range after the other.  A range that ends inside an allocation unit is
  // a small write, and do_write_small() rewrites the whole unit, so the
  // other ranges in that unit are gone from the extent map before their
  // turn comes.  Collect whole units, then every unit is in one range.
  const uint64_t au = bstore->min_alloc_size;
  for (auto p = extents.begin(); p != extents.end(); ++p) {
    uint64_t b = p2align<uint64_t>(p.get_start(), au);
    uint64_t e = std::min<uint64_t>(
      p2roundup<uint64_t>(p.get_start() + p.get_len(), au), o->onode.size);
    if (e > b) {
      units->union_insert(b, e - b);
    }
  }
}

void BlueStoreZoned::do_write_small(
  CollectionRef& c,
  OnodeRef& o,
  uint64_t offset, uint64_t length,
  uint64_t alloc_len,
  ceph::buffer::list& bl,
  WriteContext *wctx)
{
  // A small write cannot go into the allocation unit of the data around
  // it: that unit is written already and a zone takes no overwrite.  Giving
  // the write a unit and a blob of its own leaves the rest of the old unit
  // in the old blob, so an object collects one blob for every small write
  // that falls into the same unit.  Write the whole unit again instead: read
  // what the object has before and behind the new data, up to its size, and
  // put all of it into the one new blob.  Holes are written as zeros.
  ceph_assert(alloc_len == bstore->min_alloc_size);
  const uint64_t au_start = p2align<uint64_t>(offset, alloc_len);
  const uint64_t end = offset + length;
  ceph_assert(end <= au_start + alloc_len);
  const uint64_t unit_end = std::min<uint64_t>(
    au_start + alloc_len, std::max<uint64_t>(o->onode.size, end));
  auto read_old = [&](uint64_t off, uint64_t len, bufferlist *out) {
    if (len == 0) {
      return;
    }
    // _do_read() stops at the size of the object
    int r = bstore->_do_read(c.get(), o, off, len, *out, 0);
    ceph_assert(r >= 0 && out->length() <= len);
    if (out->length() < len) {
      out->append_zero(len - out->length());
    }
  };
  // The extent map must have all the data of the unit: nothing else of this
  // write context may be on its way to the same unit.  A write has a head
  // and a tail in different units, and gc_whole_units() sees to it for
  // garbage collection.
  for (auto& w : wctx->writes) {
    ceph_assert(w.logical_offset + w.length0 <= au_start ||
		w.logical_offset >= au_start + alloc_len);
  }
  bufferlist head, tail;
  read_old(au_start, offset - au_start, &head);
  read_old(end, unit_end - end, &tail);
  if (head.length() || tail.length()) {
    dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	     << " rewrites 0x" << au_start << "~" << (unit_end - au_start)
	     << std::dec << dendl;
    bufferlist unit;
    unit.claim_append(head);
    unit.claim_append(bl);
    unit.claim_append(tail);
    bl = std::move(unit);
    offset = au_start;
    length = unit_end - au_start;
  }

  uint64_t b_off = p2phase<uint64_t>(offset, alloc_len);
  uint64_t b_off0 = b_off;
  o->extent_map.punch_hole(c, offset, length, &wctx->old_extents);

  // Zero detection -- small block
  if (!bstore->cct->_conf->bluestore_zero_block_detection || !bl.is_zero()) {
    BlobRef b = c->new_blob();
    bstore->_pad_zeros(&bl, &b_off0, bstore->min_alloc_size);
    wctx->write(offset, b, alloc_len, b_off0, bl, b_off, length, false, true);
  } else { // if (bl.is_zero())
    dout(20) << __func__ << " skip small zero block " << std::hex
      << " (0x" << b_off0 << "~" << bl.length() << ")"
      << " (0x" << b_off << "~" << length << ")"
      << std::dec << dendl;
    bstore->logger->inc(l_bluestore_write_small_skipped);
    bstore->logger->inc(l_bluestore_write_small_skipped_bytes, length);
  }

  return;
}

void BlueStoreZoned::wctx_note_writes(
  TransContext *txc,
  OnodeRef& o,
  WriteContext *wctx)
{
  for (auto& w : wctx->writes) {
    for (auto& e : w.b->get_blob().get_extents()) {
      if (!e.is_valid()) {
	continue;
      }
      for_each_zone_in_range(
	e.offset, e.length, zone_size,
	[&](uint32_t zone, uint64_t zoff) {
	  if (!o->onode.zone_offset_refs.count(zone)) {
	    dout(20) << __func__ << " add ref zone 0x" << std::hex << zone
		     << " offset 0x" << zoff << std::dec << dendl;
	    txc->note_write_zone_offset(o, zone, zoff);
	  }
	});
    }
  }
}

void BlueStoreZoned::wctx_drop_refs(
  TransContext *txc,
  OnodeRef& o,
  std::set<uint32_t>& zones_with_releases)
{
  // we need to fault the entire extent range in here to determine if we've dropped
  // all refs to a zone.
  o->extent_map.fault_range(bstore->db, 0, BlueStore::OBJECT_MAX_SIZE);
  for (auto& b : o->extent_map.extent_map) {
    for (auto& e : b.blob->get_blob().get_extents()) {
      if (e.is_valid()) {
	for_each_zone_in_range(
	  e.offset, e.length, zone_size,
	  [&](uint32_t zone, uint64_t) {
	    zones_with_releases.erase(zone);
	  });
      }
    }
  }
  for (auto zone : zones_with_releases) {
    auto p = o->onode.zone_offset_refs.find(zone);
    if (p != o->onode.zone_offset_refs.end()) {
      dout(20) << __func__ << " rm ref zone 0x" << std::hex << zone
	       << " offset 0x" << p->second << std::dec << dendl;
      txc->note_release_zone_offset(o, zone, p->second);
    }
  }
}

void BlueStoreZoned::update_zone_refs(TransContext *txc, OnodeRef& o,
				       const PExtentVector& allocated,
				       const PExtentVector& released)
{
  // Maintain the onode's per-zone cleaner references (PREFIX_ZONED_CL_INFO).
  // The classic write path keeps these up to date incrementally in
  // _wctx_finish(); the v2 write path does not, so do the same work here driven
  // by the physical extents this write allocated and released -- so the cost is
  // O(write), not O(object) as a full extent-map rescan would be.

  // A newly written extent gives this onode a reference to its zone.
  for (const auto& e : allocated) {
    if (!e.is_valid()) {
      continue;
    }
    for_each_zone_in_range(
      e.offset, e.length, zone_size,
      [&](uint32_t zone, uint64_t zone_offset) {
	if (!o->onode.zone_offset_refs.count(zone)) {
	  dout(20) << __func__ << " add ref zone 0x" << std::hex << zone
		   << " offset 0x" << zone_offset << std::dec << dendl;
	  txc->note_write_zone_offset(o, zone, zone_offset);
	}
      });
  }

  // A released extent may have been this onode's last reference to its zone.
  // So may an extent of a shared blob that the write no longer uses, which
  // the caller passes with the released ones; _wctx_finish() counts these too.
  // Collect such candidate zones, then drop the ref for any the onode no longer
  // references anywhere.  Only when there is something to check do we fault the
  // extent map (mirrors _wctx_finish), and we stop early once all candidates
  // are accounted for.
  std::set<uint32_t> candidates;
  for (const auto& e : released) {
    if (e.is_valid()) {
      for_each_zone_in_range(
	e.offset, e.length, zone_size,
	[&](uint32_t zone, uint64_t) {
	  if (o->onode.zone_offset_refs.count(zone)) {
	    candidates.insert(zone);
	  }
	});
    }
  }
  if (candidates.empty()) {
    return;
  }
  o->extent_map.fault_range(bstore->db, 0, BlueStore::OBJECT_MAX_SIZE);
  for (auto& ex : o->extent_map.extent_map) {
    for (auto& pe : ex.blob->get_blob().get_extents()) {
      if (pe.is_valid()) {
	for_each_zone_in_range(
	  pe.offset, pe.length, zone_size,
	  [&](uint32_t zone, uint64_t) {
	    candidates.erase(zone);
	  });
      }
    }
    if (candidates.empty()) {
      break;
    }
  }
  for (uint32_t zone : candidates) {
    dout(20) << __func__ << " rm ref zone 0x" << std::hex << zone << std::dec << dendl;
    txc->note_release_zone_offset(o, zone, o->onode.zone_offset_refs[zone]);
  }
}

void BlueStoreZoned::clone_range_refs(
  TransContext *txc,
  OnodeRef& newo,
  uint64_t dstoff, uint64_t length)
{
  // duplicate the refs for the shared region.
  Extent dummy(dstoff);
  for (auto e = newo->extent_map.extent_map.lower_bound(dummy);
       e != newo->extent_map.extent_map.end();
       ++e) {
    if (e->logical_offset >= dstoff + length) {
      break;
    }
    for (auto& ex : e->blob->get_blob().get_extents()) {
      // note that we may introduce a new extent reference that is
      // earlier than the first zone ref.  we allow this since it is
      // a lot of work to avoid and has marginal impact on cleaning
      // performance.
      if (!ex.is_valid()) {
	continue;
      }
      for_each_zone_in_range(
	ex.offset, ex.length, zone_size,
	[&](uint32_t zone, uint64_t zoff) {
	  if (!newo->onode.zone_offset_refs.count(zone)) {
	    dout(20) << __func__ << " add ref zone 0x" << std::hex << zone
		     << " offset 0x" << zoff << std::dec
		     << " -> " << newo->oid << dendl;
	    txc->note_write_zone_offset(newo, zone, zoff);
	  }
	});
    }
  }
}

void BlueStoreZoned::rename_refs(
  TransContext *txc,
  OnodeRef& oldo,
  OnodeRef& newo)
{
  // The onode has taken the new name, and txc_finalize_kv() builds the keys
  // of the refs that this transaction adds and releases from the name the
  // onode has then.  The keys in the db have the old name, so remove them
  // here.
  auto rm_old_key = [&](uint32_t zone, uint64_t offset) {
    dout(20) << __func__ << " rm ref zone 0x" << std::hex << zone
	     << " offset 0x" << offset << std::dec
	     << " -> " << oldo->oid << dendl;
    string key;
    get_zone_offset_object_key(zone, offset, oldo->oid, &key);
    txc->t->rmkey(PREFIX_ZONED_CL_INFO, key);
  };
  // the refs that this transaction released before the rename
  for (auto p = txc->old_zone_offset_refs.begin();
       p != txc->old_zone_offset_refs.end(); ) {
    if (p->first.first == newo) {
      rm_old_key(p->first.second, p->second);
      p = txc->old_zone_offset_refs.erase(p);
    } else {
      ++p;
    }
  }
  // The refs the object has now move to the new name.  They go through
  // the transaction as new refs, so that a release later in this
  // transaction takes them back.
  for (auto& [zone, offset] : newo->onode.zone_offset_refs) {
    auto [p, added] =
      txc->new_zone_offset_refs.emplace(std::make_pair(newo, zone), offset);
    if (added) {
      rm_old_key(zone, offset);
      dout(20) << __func__ << " add ref zone 0x" << std::hex << zone
	       << " offset 0x" << offset << std::dec
	       << " -> " << newo->oid << dendl;
    }
    // else this transaction added the ref: no key has the old name
  }
}
