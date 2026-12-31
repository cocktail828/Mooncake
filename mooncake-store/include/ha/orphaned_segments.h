#pragma once

#include <algorithm>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "allocator.h"
#include "metadata/object_route.h"
#include "metadata_store.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

// A replica an HA restore put on an orphaned segment, named by the object that
// holds it so a remount finds it without walking the store. The replica can be
// gone by the time the segment is re-adopted; the lookup notices.
struct OrphanedReplica {
    route::ObjectRef object;
    ReplicaID replica_id = 0;
};

// A memory segment an HA restore brought back without its client. Every
// restored buffer on this segment points at `keepalive` and shares `lifetime`
// (valid while orphaned; serving only if already mounted when restored), and
// `charged_bytes` of them are counted as allocated on the segment until a
// client re-adopts it.
struct OrphanedSegment {
    // One member for an identified orphan, absent for an endpoint-only orphan.
    StandbySegmentInfo info;
    const StandbyRegion* Member() const {
        return info.members ? &info.members->front() : nullptr;
    }
    bool Contains(const AllocatedBuffer::Descriptor& buffer) const {
        auto* member = Member();
        return !member ||
               (buffer.buffer_address_ >= member->base &&
                buffer.buffer_address_ - member->base < member->size &&
                buffer.size_ <=
                    member->size - (buffer.buffer_address_ - member->base));
    }
    bool Matches(const Segment& segment) const {
        const auto* member = Member();
        return info.segment_name == segment.name &&
               info.transport_endpoint == segment.te_endpoint &&
               info.capacity == segment.size &&
               (!member || (member->segment_id == segment.id &&
                            member->base == segment.base));
    }
    std::shared_ptr<BufferAllocatorBase> keepalive;
    SegmentLifetime lifetime;
    uint64_t charged_bytes = 0;
    // Live memory replicas restored onto the segment, grouped by tenant so
    // TenantId is not repeated per replica and remount looks up each namespace
    // once.
    std::unordered_map<TenantId, std::vector<OrphanedReplica>, TenantIdHash>
        replicas_by_tenant;
};

// Both endpoint and legacy name aliases refer to the same group during restore.
using OrphansByAlias =
    std::unordered_map<std::string, std::map<uint64_t, OrphanedSegment*>>;

inline OrphanedSegment* FindOrphanForAddress(
    const OrphansByAlias& aliases, const AllocatedBuffer::Descriptor& buffer) {
    const auto it = aliases.find(buffer.transport_endpoint_);
    if (it == aliases.end()) return nullptr;
    auto next = it->second.upper_bound(buffer.buffer_address_);
    if (next == it->second.begin()) return nullptr;
    auto* orphan = std::prev(next)->second;
    const auto* member = orphan->Member();
    if (member && buffer.buffer_address_ < member->base) return nullptr;
    if (member && buffer.buffer_address_ - member->base >= member->size)
        return nullptr;
    return orphan;
}

// Callers hold master_state_mutex_: shared for lookups, exclusive for adoption.
class OrphanedSegments {
   public:
    void Reset(std::deque<OrphanedSegment> orphans) {
        by_name_.clear();
        name_by_endpoint_.clear();
        for (auto& orphan : orphans) {
            const auto name = orphan.info.segment_name;
            name_by_endpoint_[orphan.info.transport_endpoint] = name;
            by_name_[name].push_back(std::move(orphan));
        }
    }

    bool empty() const { return by_name_.empty(); }

    template <typename Func>
    void ForEachChargedSegment(Func&& fn) const {
        for (const auto& [name, group] : by_name_) {
            for (const auto& orphan : group)
                if (orphan.charged_bytes > 0) fn(name, orphan.charged_bytes);
        }
    }

    const OrphanedSegment* Previous(const OrphanedSegment& next) const {
        const auto it = name_by_endpoint_.find(next.info.transport_endpoint);
        if (it == name_by_endpoint_.end()) return nullptr;
        for (const auto& old : by_name_.at(it->second)) {
            if (!old.Member() && !next.Member()) return &old;
            if (old.Member() && next.Member() &&
                old.info.segment_name == next.info.segment_name &&
                *old.Member() == *next.Member())
                return &old;
        }
        return nullptr;
    }

    ErrorCode Validate(const Segment& segment, const UUID& owner) const {
        const auto by_endpoint = name_by_endpoint_.find(segment.te_endpoint);
        if (by_endpoint != name_by_endpoint_.end() &&
            by_endpoint->second != segment.name)
            return ErrorCode::INVALID_PARAMS;
        const auto group = by_name_.find(segment.name);
        if (group == by_name_.end()) {
            for (const auto& [name, siblings] : by_name_)
                for (const auto& orphan : siblings)
                    if (orphan.Member() &&
                        orphan.Member()->segment_id == segment.id)
                        return ErrorCode::INVALID_PARAMS;
            return ErrorCode::OK;
        }
        if (segment.protocol == "cxl")
            return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
        const auto* orphan = Find(segment);
        return orphan && (!orphan->Member() ||
                          orphan->Member()->owner_client_id == owner)
                   ? ErrorCode::OK
                   : ErrorCode::INVALID_PARAMS;
    }

    const OrphanedSegment* Find(const Segment& segment) const {
        const auto group = by_name_.find(segment.name);
        if (group == by_name_.end()) return nullptr;
        for (const auto& orphan : group->second)
            if (orphan.Matches(segment)) return &orphan;
        return nullptr;
    }

    void Adopt(const Segment& segment) {
        auto group = by_name_.find(segment.name);
        if (group == by_name_.end()) return;
        std::erase_if(group->second, [&](const auto& orphan) {
            return orphan.Matches(segment);
        });
        if (group->second.empty()) {
            name_by_endpoint_.erase(segment.te_endpoint);
            by_name_.erase(group);
        }
    }

   private:
    std::unordered_map<std::string, std::vector<OrphanedSegment>> by_name_;
    std::unordered_map<std::string, std::string> name_by_endpoint_;
};

}  // namespace mooncake
