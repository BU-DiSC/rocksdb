//  Copyright (c) Meta Platforms, Inc. and affiliates.
//
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// FADE (FAst DEletes) delete-persistence helpers, after Lethe (Sarkar et al.,
// SIGMOD 2020, section 4.1). FADE bounds how long a tombstone can live in the
// LSM tree by giving every tree level a time-to-live d_i that grows with the
// size ratio T. A tombstone is dropped once it is compacted into the last
// level, so the TTLs of the L levels above the last sum to the delete
// persistence threshold D_th:
//
//   d_0 = D_th * (T - 1) / (T^L - 1),  d_i = T * d_{i-1}
//
// A file at tree level k has an expired tombstone once its oldest tombstone is
// older than the cumulative deadline d_0 + ... + d_k. The levels split D_th
// minus FadeSlack, so that the compaction into the last level starts by D_th.

#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <vector>

#include "db/dbformat.h"
#include "db/seqno_to_time_mapping.h"
#include "db/tombstone_dpt.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

// Returns, for each of the `num_tree_levels` levels of the tree (level 0
// first), the fraction of a threshold that a tombstone may have spent by the
// time it leaves that level. The last entry is exactly 1. When `size_ratio`
// is not above 1 the threshold is split uniformly across levels. Returns an
// empty vector when the tree has no levels.
inline std::vector<long double> FadeLevelFractions(double size_ratio,
                                                   int num_tree_levels) {
  std::vector<long double> fractions;
  if (num_tree_levels <= 0) {
    return fractions;
  }
  fractions.reserve(num_tree_levels);
  const long double levels = static_cast<long double>(num_tree_levels);
  const long double ratio = static_cast<long double>(size_ratio);
  for (int k = 0; k < num_tree_levels; ++k) {
    long double fraction;
    if (ratio <= 1.0L) {
      fraction = (k + 1) / levels;
    } else {
      // Sum of d_0 * T^j for j in [0, k], in closed form.
      fraction =
          (std::pow(ratio, k + 1) - 1.0L) / (std::pow(ratio, levels) - 1.0L);
    }
    if (!(fraction < 1.0L)) {
      fraction = 1.0L;
    }
    fractions.push_back(fraction);
  }
  fractions.back() = 1.0L;
  return fractions;
}

// Longest period of the FADE trigger, so that large thresholds still react
// within a minute.
constexpr uint64_t kFadeMaxTriggerPeriodSeconds = 60;

// Period, in seconds, of the FADE trigger for a column family threshold
// `dpt`. The seqno-to-time mapping dates writes to within one recording
// cadence (dpt / kMaxSeqnoTimePairsPerCF), so checking more often gains
// nothing.
inline uint64_t FadeTriggerPeriod(uint64_t dpt) {
  return std::clamp<uint64_t>(dpt / kMaxSeqnoTimePairsPerCF, 1,
                              kFadeMaxTriggerPeriodSeconds);
}

// Seconds of a threshold held back from the level deadlines: an expiry is
// noticed up to one trigger period late, plus up to one second because
// deadlines are whole seconds. The trigger runs at least this often for any
// threshold `dpt` (thresholds of individual tombstones are checked every
// second). The time the compaction itself takes is not covered.
inline uint64_t FadeSlack(uint64_t dpt) { return FadeTriggerPeriod(dpt) + 1; }

// The part of threshold `dpt` that the tree levels split.
inline uint64_t FadeBudget(uint64_t dpt) {
  const uint64_t slack = FadeSlack(dpt);
  return dpt > slack ? dpt - slack : 0;
}

// The part of `dpt` given by `fraction`, in whole seconds. A fraction of 1
// yields exactly `dpt`.
inline uint64_t FadeDeadline(uint64_t dpt, long double fraction) {
  if (!(fraction < 1.0L)) {
    return dpt;
  }
  return static_cast<uint64_t>(static_cast<long double>(dpt) * fraction);
}

// Returns the cumulative deadline, in seconds since the tombstone was written,
// for each of the `num_tree_levels` levels of the tree (level 0 first). The
// last entry always equals `dth`. Returns an empty vector when FADE is
// disabled (`dth` is 0) or the tree has no levels.
inline std::vector<uint64_t> FadeLevelDeadlines(uint64_t dth, double size_ratio,
                                                int num_tree_levels) {
  std::vector<uint64_t> deadlines;
  if (dth == 0) {
    return deadlines;
  }
  for (long double f : FadeLevelFractions(size_ratio, num_tree_levels)) {
    deadlines.push_back(FadeDeadline(dth, f));
  }
  return deadlines;
}

// Never expires.
constexpr uint64_t kFadeNoExpiry = std::numeric_limits<uint64_t>::max();

// The time after which the tombstones of a file (or memtable) at a tree level
// with cumulative fraction `fraction` (FadeLevelFractions) of each threshold's
// budget (FadeBudget) have expired: the
// earliest of the column family's deadline for the oldest tombstone, written
// at `oldest_tombstone_time` (0 if none or unknown), under threshold `cf_dpt`
// (0 if off), and the deadlines of the tombstones with their own thresholds.
// The tombstones have expired once the current time is past the result.
inline uint64_t FadeExpiryTime(uint64_t oldest_tombstone_time, uint64_t cf_dpt,
                               const TombstoneDptMap& tombstone_dpts,
                               long double fraction) {
  auto deadline = [fraction](uint64_t write_time, uint64_t dpt) {
    const uint64_t d = FadeDeadline(FadeBudget(dpt), fraction);
    return write_time > kFadeNoExpiry - d ? kFadeNoExpiry : write_time + d;
  };
  uint64_t expiry = kFadeNoExpiry;
  if (cf_dpt > 0 && oldest_tombstone_time != 0) {
    expiry = deadline(oldest_tombstone_time, cf_dpt);
  }
  for (const TombstoneDpt& e : tombstone_dpts.entries()) {
    expiry = std::min(expiry, deadline(e.write_time, e.dpt));
  }
  return expiry;
}

// Write time given to tombstones whose actual write time is unknown, such as
// those replayed from the WAL: the earliest possible, so they expire at once.
constexpr uint64_t kUnknownTombstoneTime = 1;

// Returns the earlier of two tombstone times, where 0 means none.
inline uint64_t EarlierTombstoneTime(uint64_t a, uint64_t b) {
  if (a == 0) {
    return b;
  }
  if (b == 0) {
    return a;
  }
  return std::min(a, b);
}

// Estimates the write time of the tombstone with sequence number `seqno`.
// The seqno-to-time mapping yields a time no later than the actual write,
// so the estimate errs towards expiring early. Returns 0 when there is no
// tombstone (`seqno` is kMaxSequenceNumber), and `fallback` when there is no
// mapping or the mapping does not cover `seqno`.
inline uint64_t EstimateTombstoneTime(const SeqnoToTimeMapping* mapping,
                                      SequenceNumber seqno,
                                      uint64_t fallback) {
  if (seqno == kMaxSequenceNumber) {
    return 0;
  }
  uint64_t t = kUnknownTimeBeforeAll;
  if (mapping != nullptr && !mapping->Empty()) {
    t = mapping->GetProximalTimeBeforeSeqno(seqno);
  }
  return t != kUnknownTimeBeforeAll ? t : fallback;
}

}  // namespace ROCKSDB_NAMESPACE
