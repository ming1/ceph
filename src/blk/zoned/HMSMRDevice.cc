// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 * Copyright (C) 2020 Abutalib Aghayev
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "HMSMRDevice.h"
extern "C" {
#include <libzbd/zbd.h>
}
#include "common/debug.h"
#include "common/errno.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "smrbdev(" << this << " " << path << ") "

using namespace std;

HMSMRDevice::HMSMRDevice(CephContext* cct,
			 aio_callback_t cb,
			 void *cbpriv,
			 aio_callback_t d_cb,
			 void *d_cbpriv)
  : KernelDevice(cct, cb, cbpriv, d_cb, d_cbpriv)
{
}

bool HMSMRDevice::support(const std::string& path)
{
  if (zbd_device_is_zoned(path.c_str()) != 1) {
    return false;
  }
  // Only a host-managed device is handled as zoned.  A host-aware device
  // takes random writes, and a store on it is a normal one; kernels before
  // 6.8 report such a device as zoned too.
  struct zbd_info info;
  int fd = zbd_open(path.c_str(), O_RDONLY, &info);
  if (fd < 0) {
    // _post_open() reports the error
    return true;
  }
  zbd_close(fd);
  return info.model == ZBD_DM_HOST_MANAGED;
}

int HMSMRDevice::_post_open()
{
  dout(10) << __func__ << dendl;

  zbd_fd = zbd_open(path.c_str(), O_RDWR | O_DIRECT | O_LARGEFILE, nullptr);
  int r;
  if (zbd_fd < 0) {
    r = errno;
    derr << __func__ << " zbd_open failed on " << path << ": "
	 << cpp_strerror(r) << dendl;
    return -r;
  }

  unsigned int nr_zones = 0;
  std::vector<zbd_zone> zones;
  if (zbd_report_nr_zones(zbd_fd, 0, 0, ZBD_RO_NOT_WP, &nr_zones) != 0) {
    r = -errno;
    derr << __func__ << " zbd_report_nr_zones failed on " << path << ": "
	 << cpp_strerror(r) << dendl;
    goto fail;
  }

  zones.resize(nr_zones);
  if (zbd_report_zones(zbd_fd, 0, 0, ZBD_RO_NOT_WP, zones.data(), &nr_zones) != 0) {
    r = -errno;
    derr << __func__ << " zbd_report_zones failed on " << path << dendl;
    goto fail;
  }

  // BlueFS lives in the conventional zones at the start of the device, and
  // everything else works in zones of one size.  Refuse a device that does
  // not fit, e.g. a ZNS SSD, which has no conventional zones.
  if (nr_zones == 0) {
    derr << __func__ << " " << path << " has no conventional zones" << dendl;
    r = -EINVAL;
    goto fail;
  }
  zone_size = zbd_zone_len(&zones[0]);
  if (zone_size == 0) {
    derr << __func__ << " " << path << " reports a zone size of 0" << dendl;
    r = -EINVAL;
    goto fail;
  }
  for (unsigned i = 0; i < nr_zones; ++i) {
    if (!zbd_zone_cnv(&zones[i]) ||
	zbd_zone_start(&zones[i]) != i * zone_size ||
	zbd_zone_len(&zones[i]) != zone_size) {
      derr << __func__ << " " << path << " zone at 0x" << std::hex
	   << zbd_zone_start(&zones[i]) << " length 0x"
	   << zbd_zone_len(&zones[i]) << std::dec
	   << ": the conventional zones must be at the start of the device"
	   << " and of one size" << dendl;
      r = -EINVAL;
      goto fail;
    }
  }
  conventional_region_size = nr_zones * zone_size;

  // Linux allows a last zone smaller than the others (a runt zone).  The
  // allocator and the freelist work in zones of one size, so leave it unused,
  // as dm-zoned does.  refresh_size() does the same when the size is read
  // again, e.g. by bluefs-bdev-expand.
  if (size % zone_size) {
    dout(1) << __func__ << " " << path << " leaving the last zone unused: 0x"
	    << std::hex << size % zone_size
	    << " bytes, smaller than the zone size 0x" << zone_size << std::dec
	    << dendl;
    size -= size % zone_size;
  }
  if (size <= conventional_region_size) {
    derr << __func__ << " " << path << " has no sequential zones" << dendl;
    r = -EINVAL;
    goto fail;
  }

  dout(10) << __func__ << " setting zone size to " << zone_size
	   << " and conventional region size to " << conventional_region_size
           << dendl;

  return 0;

fail:
  zbd_close(zbd_fd);
  zbd_fd = -1;
  return r;
}

int HMSMRDevice::refresh_size()
{
  int r = KernelDevice::refresh_size();
  // zone_size is 0 until _post_open(), which rounds the size the first time
  if (r == 0 && zone_size) {
    size -= size % zone_size;
  }
  return r;
}

void HMSMRDevice::_pre_close()
{
  if (zbd_fd >= 0) {
    zbd_close(zbd_fd);
    zbd_fd = -1;
  }
}

void HMSMRDevice::reset_all_zones()
{
  dout(10) << __func__ << dendl;
  if (zbd_reset_zones(zbd_fd, conventional_region_size, 0) != 0) {
    derr << __func__ << " resetting the sequential zones failed: "
	 << cpp_strerror(errno) << dendl;
    ceph_abort("zbd_reset_zones failed");
  }
}

void HMSMRDevice::reset_zone(uint64_t zone)
{
  dout(10) << __func__ << " zone 0x" << std::hex << zone << std::dec << dendl;
  if (zbd_reset_zones(zbd_fd, zone * zone_size, zone_size) != 0) {
    derr << __func__ << " resetting zone failed for zone 0x" << std::hex
	 << zone << std::dec << dendl;
    ceph_abort("zbd_reset_zones failed");
  }
}

std::vector<uint64_t> HMSMRDevice::get_zones()
{
  std::vector<zbd_zone> zones;
  unsigned int num_zones = size / zone_size;
  zones.resize(num_zones);

  int r = zbd_report_zones(zbd_fd, 0, 0, ZBD_RO_ALL, zones.data(), &num_zones);
  if (r != 0) {
    derr << __func__ << " zbd_report_zones failed on " << path << ": "
	 << cpp_strerror(errno) << dendl;
    ceph_abort("zbd_report_zones failed");
  }

  std::vector<uint64_t> wp(num_zones);
  for (unsigned i = 0; i < num_zones; ++i) {
    // The write pointer of a full zone is not defined.  Some devices report
    // the end of the zone there, others an invalid value (zloop: all ones).
    // Callers expect the end of the zone.
    if (zbd_zone_full(&zones[i])) {
      wp[i] = zbd_zone_start(&zones[i]) + zbd_zone_len(&zones[i]);
    } else {
      wp[i] = zbd_zone_wp(&zones[i]);
    }
  }
  return wp;
}
