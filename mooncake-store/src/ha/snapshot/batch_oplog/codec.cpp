#include "ha/snapshot/batch_oplog/codec.h"

#include <algorithm>
#include <limits>
#include <utility>

#include <ylt/struct_pack.hpp>

namespace mooncake {

namespace {

// A required envelope separates member-aware artifacts from both the
// historical vector and experimental single-identity vector layouts.
struct RegionSnapshot {
    uint32_t version;
    std::vector<StandbySegmentInfo> endpoints;
    YLT_REFL(RegionSnapshot, version, endpoints);
};

template <typename T>
tl::expected<T, std::string> Decode(const std::vector<uint8_t>& encoded,
                                    const char* artifact) {
    T decoded;
    if (struct_pack::deserialize_to(decoded, encoded) !=
        struct_pack::errc::ok) {
        return tl::make_unexpected(std::string("Invalid ") + artifact);
    }
    return decoded;
}

template <typename T>
std::vector<uint8_t> Encode(const T& value) {
    return struct_pack::serialize<std::vector<uint8_t>>(value);
}

}  // namespace

std::vector<uint8_t> EncodeBatchOpLogSnapshotWeightMetadata(
    const WeightMetadataSnapshot& snapshot) {
    return Encode(snapshot);
}

tl::expected<WeightMetadataSnapshot, std::string>
DecodeBatchOpLogSnapshotWeightMetadata(const std::vector<uint8_t>& encoded) {
    return Decode<WeightMetadataSnapshot>(encoded, "snapshot weight metadata");
}

std::vector<uint8_t> EncodeBatchOpLogSnapshotSegments(
    const std::vector<StandbySegmentInfo>& segments) {
    if (std::any_of(segments.begin(), segments.end(), [](const auto& segment) {
            return segment.members.has_value();
        }))
        return Encode(RegionSnapshot{2, segments});
    return Encode(segments);
}

tl::expected<std::vector<StandbySegmentInfo>, std::string>
DecodeBatchOpLogSnapshotSegments(const std::vector<uint8_t>& encoded) {
    if (auto snapshot = Decode<RegionSnapshot>(encoded, "region snapshot")) {
        if (snapshot->version != 2)
            return tl::make_unexpected("Unknown region snapshot version");
        return std::move(snapshot->endpoints);
    }
    return Decode<std::vector<StandbySegmentInfo>>(encoded,
                                                   "snapshot segments");
}

std::vector<uint8_t> EncodeBatchOpLogSnapshotObjectChunk(
    uint64_t chunk_index, std::vector<StandbyObjectEntry> objects) {
    return Encode(
        BatchOpLogSnapshotObjectChunk{chunk_index, std::move(objects)});
}

tl::expected<BatchOpLogSnapshotObjectChunk, std::string>
DecodeBatchOpLogSnapshotObjectChunk(const std::vector<uint8_t>& encoded,
                                    uint64_t expected_chunk_index,
                                    uint64_t expected_object_count) {
    auto decoded =
        Decode<BatchOpLogSnapshotObjectChunk>(encoded, "snapshot object chunk");
    if (!decoded) {
        return decoded;
    }
    if (decoded->chunk_index != expected_chunk_index) {
        return tl::make_unexpected("Snapshot object chunk index mismatch");
    }
    if (expected_object_count > std::numeric_limits<size_t>::max() ||
        decoded->objects.size() != expected_object_count) {
        return tl::make_unexpected("Snapshot object chunk count mismatch");
    }
    return decoded;
}

}  // namespace mooncake
