#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/oplog/oplog_types.h"

#include <gtest/gtest.h>

#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {

namespace {

struct LegacyEndpoint {
    std::string name;
    std::string endpoint;
    uint64_t capacity;
    bool memory;
    std::string path;
    YLT_REFL(LegacyEndpoint, name, endpoint, capacity, memory, path);
};

struct LegacyStandbyObjectMetadata {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<Replica::Descriptor> replicas;
    std::string group_id;
    ObjectDataType data_type{ObjectDataType::UNKNOWN};

    YLT_REFL(LegacyStandbyObjectMetadata, client_id, size, replicas, group_id,
             data_type);
};

struct LegacyStandbyObjectEntry {
    std::string tenant_id{"default"};
    std::string key;
    LegacyStandbyObjectMetadata metadata;

    YLT_REFL(LegacyStandbyObjectEntry, tenant_id, key, metadata);
};

struct LegacyBatchOpLogSnapshotObjectChunk {
    uint64_t chunk_index{0};
    std::vector<LegacyStandbyObjectEntry> objects;

    YLT_REFL(LegacyBatchOpLogSnapshotObjectChunk, chunk_index, objects);
};

}  // namespace

TEST(BatchOpLogSnapshotCodecTest, SegmentsRoundTrip) {
    std::vector<StandbySegmentInfo> segments{{
        .segment_name = "segment-1",
        .transport_endpoint = "127.0.0.1:12345",
        .capacity = 4096,
        .is_memory_segment = true,
        .file_path = "",
    }};

    auto decoded = DecodeBatchOpLogSnapshotSegments(
        EncodeBatchOpLogSnapshotSegments(segments));

    ASSERT_TRUE(decoded) << decoded.error();
    ASSERT_EQ(1u, decoded->size());
    EXPECT_EQ("segment-1", decoded->front().segment_name);
    EXPECT_EQ("127.0.0.1:12345", decoded->front().transport_endpoint);
    EXPECT_EQ(4096u, decoded->front().capacity);
    EXPECT_TRUE(decoded->front().is_memory_segment);
}

TEST(BatchOpLogSnapshotCodecTest, RegionSnapshotVersionBoundary) {
    // Release bytes for vector<StandbySegmentInfo> from upstream 1675ca8c.
    const std::vector<uint8_t> old{0xaa, 0x2b, 0x24, 0x6a, 1, 1, 0x73,
                                   1,    0x65, 0,    4,    0, 0, 0,
                                   0,    0,    0,    1,    0};
    auto endpoints = DecodeBatchOpLogSnapshotSegments(old);
    ASSERT_TRUE(endpoints);
    ASSERT_EQ(1u, endpoints->size());
    auto& endpoint = endpoints->front();
    EXPECT_FALSE(endpoint.members);
    EXPECT_EQ(1024u, endpoint.capacity);
    endpoint.members.emplace().push_back({{0, 1}, 4096, 1024, {0, 2}});
    auto encoded = EncodeBatchOpLogSnapshotSegments(*endpoints);
    std::vector<LegacyEndpoint> old_reader;
    EXPECT_NE(struct_pack::errc::ok,
              struct_pack::deserialize_to(old_reader, encoded));
    auto decoded = DecodeBatchOpLogSnapshotSegments(encoded);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(endpoint.members, decoded->front().members);

    // An old log reader can deserialize a new mount and loses its identity.
    SegmentMountOp mount{"s", "e",        1024, true,
                         "",  UUID{0, 1}, 4096, UUID{0, 2}};
    LegacyEndpoint legacy_mount;
    EXPECT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(legacy_mount,
                                          struct_pack::serialize(mount)));
    EXPECT_EQ("e", legacy_mount.endpoint);
    EXPECT_EQ(1024u, legacy_mount.capacity);
}

TEST(BatchOpLogSnapshotCodecTest,
     RejectInvalidRegionBaselineWithoutReplacingCatalog) {
    StandbySegmentInfo info{"s", "e", 128, true, ""};
    auto& members = info.members.emplace();
    members.push_back({{1, 1}, 1024, 64, {2, 2}});
    members.push_back({{1, 2}, 1088, 64, {2, 2}});
    StandbySegmentRegistry registry;
    ASSERT_TRUE(registry.Load({info}));
    for (int fault = 0; fault < 7; ++fault) {
        std::vector<StandbySegmentInfo> bad{info};
        auto& region = bad.front().members->back();
        switch (fault) {
            case 0:
                bad.front().capacity++;
                break;
            case 1:
                region.size = 0;
                break;
            case 2:
                region.base--;
                break;
            case 3:
                region.base = UINT64_MAX;
                break;
            case 4:
                region.segment_id = members.front().segment_id;
                break;
            case 5:
                bad.push_back(info);
                break;
            case 6:
                bad.push_back(info);
                bad.back().transport_endpoint = "other";
                break;
        }
        SCOPED_TRACE(fault);
        EXPECT_FALSE(registry.Load(bad));
        EXPECT_EQ(info.members, registry.GetSegment("e")->members);
    }
}

TEST(BatchOpLogSnapshotCodecTest, ObjectChunkRoundTripsAndChecksEnvelope) {
    StandbyObjectMetadata metadata;
    metadata.client_id = {1, 2};
    metadata.size = 8192;
    metadata.group_id = "group";
    metadata.hard_pinned = true;
    metadata.session_id = "session-snapshot";
    metadata.object_checksum = 0;
    metadata.residency_affinity_id = "snapshot-affinity";
    std::vector<StandbyObjectEntry> objects{
        {.tenant_id = "tenant", .key = "key", .metadata = metadata}};
    auto encoded = EncodeBatchOpLogSnapshotObjectChunk(7, std::move(objects));

    auto decoded = DecodeBatchOpLogSnapshotObjectChunk(encoded, 7, 1);

    ASSERT_TRUE(decoded) << decoded.error();
    EXPECT_EQ(7u, decoded->chunk_index);
    ASSERT_EQ(1u, decoded->objects.size());
    EXPECT_EQ("tenant", decoded->objects[0].tenant_id);
    EXPECT_EQ("key", decoded->objects[0].key);
    EXPECT_EQ(UUID(1, 2), decoded->objects[0].metadata.client_id);
    EXPECT_EQ(8192u, decoded->objects[0].metadata.size);
    EXPECT_EQ("group", decoded->objects[0].metadata.group_id);
    EXPECT_TRUE(decoded->objects[0].metadata.hard_pinned.value_or(false));
    EXPECT_EQ(decoded->objects[0].metadata.session_id.value_or(""),
              "session-snapshot");
    ASSERT_TRUE(decoded->objects[0].metadata.object_checksum.has_value());
    EXPECT_EQ(decoded->objects[0].metadata.object_checksum.value(), 0U);
    EXPECT_EQ(decoded->objects[0].metadata.residency_affinity_id.value_or(""),
              "snapshot-affinity");

    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(encoded, 8, 1));
    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(encoded, 7, 300000000));
}

TEST(BatchOpLogSnapshotCodecTest, OldObjectChunkDefaultsHardPinnedToFalse) {
    LegacyBatchOpLogSnapshotObjectChunk old_chunk{
        0, {{"tenant", "key", {{1, 2}, 8192, {}, "group", {}}}}};
    auto old_encoded = struct_pack::serialize(old_chunk);
    std::vector<uint8_t> encoded(old_encoded.begin(), old_encoded.end());

    auto decoded = DecodeBatchOpLogSnapshotObjectChunk(encoded, 0, 1);

    ASSERT_TRUE(decoded) << decoded.error();
    EXPECT_FALSE(decoded->objects[0].metadata.hard_pinned.value_or(false));
    EXPECT_FALSE(decoded->objects[0].metadata.session_id.has_value());
    EXPECT_FALSE(decoded->objects[0].metadata.object_checksum.has_value());
}

TEST(BatchOpLogSnapshotCodecTest, RejectsTruncatedArtifacts) {
    auto segments = EncodeBatchOpLogSnapshotSegments({});
    auto objects = EncodeBatchOpLogSnapshotObjectChunk(
        0, std::vector<StandbyObjectEntry>{
               {.tenant_id = "default", .key = "key", .metadata = {}}});
    segments.pop_back();
    objects.pop_back();

    EXPECT_FALSE(DecodeBatchOpLogSnapshotSegments(segments));
    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(objects, 0, 1));
}

}  // namespace mooncake::test
