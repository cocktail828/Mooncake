#include "metadata_store.h"

#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <unordered_set>

namespace mooncake {

namespace {

bool ValidMember(const StandbyRegion& region) {
    return region.size != 0 &&
           region.base <= std::numeric_limits<uintptr_t>::max() &&
           region.size <= std::numeric_limits<uintptr_t>::max() - region.base;
}

bool Overlap(const StandbyRegion& a, const StandbyRegion& b) {
    return a.base < b.base + b.size && b.base < a.base + a.size;
}

}  // namespace

bool ValidateStandbySegments(const std::vector<StandbySegmentInfo>& segments) {
    std::unordered_set<std::string> endpoints;
    std::set<UUID> ids;
    for (const auto& info : segments) {
        if (info.transport_endpoint.empty() ||
            !endpoints.insert(info.transport_endpoint).second)
            return false;
        if (!info.members) continue;
        if (!info.is_memory_segment || info.segment_name.empty() ||
            info.members->empty())
            return false;
        uint64_t sum = 0;
        std::map<uint64_t, uint64_t> ranges;
        for (const auto& region : *info.members) {
            if (!ValidMember(region) || !ids.insert(region.segment_id).second ||
                region.size > std::numeric_limits<uint64_t>::max() - sum)
                return false;
            auto next = ranges.lower_bound(region.base);
            if ((next != ranges.end() &&
                 region.base + region.size > next->first) ||
                (next != ranges.begin() &&
                 std::prev(next)->second > region.base))
                return false;
            ranges.emplace_hint(next, region.base, region.base + region.size);
            sum += region.size;
        }
        if (sum != info.capacity) return false;
    }
    return true;
}

bool StandbySegmentRegistry::Load(
    const std::vector<StandbySegmentInfo>& segments) {
    if (!ValidateStandbySegments(segments)) return false;
    decltype(segments_by_endpoint_) next;
    decltype(endpoint_by_id_) ids;
    for (const auto& info : segments) {
        next.emplace(info.transport_endpoint, info);
        if (info.members)
            for (const auto& region : *info.members)
                ids.emplace(region.segment_id, info.transport_endpoint);
    }
    std::unique_lock lock(mutex_);
    segments_by_endpoint_.swap(next);
    endpoint_by_id_.swap(ids);
    return true;
}

bool StandbySegmentRegistry::OnSegmentMount(const StandbySegmentInfo& info) {
    std::unique_lock lock(mutex_);
    const auto existing = segments_by_endpoint_.find(info.transport_endpoint);
    if (!info.members) {
        if (existing != segments_by_endpoint_.end() && existing->second.members)
            return false;
        segments_by_endpoint_[info.transport_endpoint] = info;
        return true;
    }
    if (info.members->size() != 1 || !info.is_memory_segment ||
        info.segment_name.empty() || info.transport_endpoint.empty())
        return false;
    const auto& incoming = info.members->front();
    if (!ValidMember(incoming) || incoming.size != info.capacity) return false;
    const auto id = endpoint_by_id_.find(incoming.segment_id);
    if (id != endpoint_by_id_.end()) {
        return id->second == info.transport_endpoint &&
               existing->second.segment_name == info.segment_name &&
               std::find(existing->second.members->begin(),
                         existing->second.members->end(),
                         incoming) != existing->second.members->end();
    }
    if (existing == segments_by_endpoint_.end()) {
        segments_by_endpoint_.emplace(info.transport_endpoint, info);
        endpoint_by_id_.emplace(incoming.segment_id, info.transport_endpoint);
        return true;
    }
    auto& record = existing->second;
    if (!record.members || record.segment_name != info.segment_name ||
        incoming.size >
            std::numeric_limits<uint64_t>::max() - record.capacity ||
        std::any_of(
            record.members->begin(), record.members->end(),
            [&](const auto& other) { return Overlap(other, incoming); }))
        return false;
    record.members->push_back(incoming);
    endpoint_by_id_.emplace(incoming.segment_id, info.transport_endpoint);
    record.capacity += incoming.size;
    return true;
}

bool StandbySegmentRegistry::OnSegmentUnmount(const std::string& endpoint,
                                              std::optional<UUID> id) {
    std::unique_lock lock(mutex_);
    if (id) {
        const auto known = endpoint_by_id_.find(*id);
        if (known != endpoint_by_id_.end() && known->second != endpoint)
            return false;
    }
    auto it = segments_by_endpoint_.find(endpoint);
    if (it == segments_by_endpoint_.end()) return true;
    auto& record = it->second;
    // Historical unmount records had no segment id and represented the
    // complete endpoint. Remove all identified siblings for compatibility.
    if (!id) {
        if (record.members) {
            for (const auto& member : *record.members)
                endpoint_by_id_.erase(member.segment_id);
        }
        segments_by_endpoint_.erase(it);
        return true;
    }
    if (!record.members) return false;
    if (id) {
        auto& members = *record.members;
        auto member = std::find_if(
            members.begin(), members.end(),
            [&](const auto& region) { return region.segment_id == *id; });
        if (member == members.end()) return true;
        record.capacity -= member->size;
        members.erase(member);
        endpoint_by_id_.erase(*id);
        if (!members.empty()) return true;
    }
    segments_by_endpoint_.erase(it);
    return true;
}

bool StandbySegmentRegistry::OnSegmentUpdate(const StandbySegmentInfo& info) {
    if (info.members) return OnSegmentMount(info);
    std::unique_lock lock(mutex_);
    auto it = segments_by_endpoint_.find(info.transport_endpoint);
    if (it == segments_by_endpoint_.end()) {
        segments_by_endpoint_[info.transport_endpoint] = info;
        return true;
    }
    // Old update payloads do not carry region identity. Preserve the
    // identified members while refreshing the endpoint metadata.
    if (it->second.members) {
        // An old payload has no region identity. Its descriptive fields must
        // still agree with the identified record, otherwise accepting it
        // would pair old members with a different segment identity.
        if (info.segment_name != it->second.segment_name ||
            info.is_memory_segment != it->second.is_memory_segment ||
            info.file_path != it->second.file_path)
            return false;
        it->second.capacity = 0;
        for (const auto& member : *it->second.members)
            it->second.capacity += member.size;
    } else {
        it->second = info;
    }
    return true;
}

bool StandbySegmentRegistry::HasSegment(
    const std::string& transport_endpoint) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return segments_by_endpoint_.find(transport_endpoint) !=
           segments_by_endpoint_.end();
}

std::optional<StandbySegmentInfo> StandbySegmentRegistry::GetSegment(
    const std::string& transport_endpoint) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = segments_by_endpoint_.find(transport_endpoint);
    if (it == segments_by_endpoint_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<StandbySegmentInfo> StandbySegmentRegistry::GetAllSegments() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::vector<StandbySegmentInfo> result;
    result.reserve(segments_by_endpoint_.size());
    for (const auto& [endpoint, info] : segments_by_endpoint_) {
        result.push_back(info);
    }
    return result;
}

void StandbySegmentRegistry::Clear() {
    std::lock_guard<std::shared_mutex> lock(mutex_);
    segments_by_endpoint_.clear();
    endpoint_by_id_.clear();
}

}  // namespace mooncake
