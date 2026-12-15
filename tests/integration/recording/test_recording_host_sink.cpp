#include "test_recording_host_sink_common.h"

using namespace host_sink_fixture;

namespace {

// A caller-forced rotation between two sample runs. Each new segment is primed with the recorder's
// preamble, which is returned; the sink closes before the caller reads the segments back.
std::vector<std::byte> capture_two_segments(const rotating_sink::options &opts)
{
    rotating_sink rs{opts};
    flat_recorder rec{rs, 64u * 1024u, [n = std::uint64_t{0}]() mutable { return ++n; }};
    rec.open(make_node(5), topic_capture_rule{});
    rs.prime_preamble(rec.preamble());
    const std::vector<std::byte> preamble_bytes{rec.preamble().begin(), rec.preamble().end()};

    recording_sink tap{rec};
    deliver_samples(tap, "seg/a", "first-", 0, 3);
    drain_recorder(rec);

    rs.rotate();
    deliver_samples(tap, "seg/a", "second-", 100, 3);
    drain_recorder(rec);
    return preamble_bytes;
}

}

TEST_CASE("recording_host_sink file_sink is byte_identical to the in-memory sink", "[recording_host_sink][file]")
{
    in_memory_byte_sink mem;
    capture_session(mem);
    const std::vector<std::byte> expected{mem.bytes().begin(), mem.bytes().end()};

    const std::filesystem::path path = unique_path("byte_identical").replace_extension(".plxr");
    {
        file_sink fs{path};
        capture_session(fs);
    }
    const std::vector<std::byte> got = read_file(path);
    std::filesystem::remove(path);

    REQUIRE(got == expected);
    REQUIRE_FALSE(expected.empty());
}

TEST_CASE("recording_host_sink rotating_sink keep_n retention keeps the newest segments", "[recording_host_sink][rotating]")
{
    const std::filesystem::path dir = unique_path("keep_n");
    std::filesystem::create_directories(dir);

    rotating_sink::options opts;
    opts.directory = dir;
    opts.basename  = "cap";
    opts.keep      = 2;

    // The sink holds its active segment file open for its lifetime, and Windows cannot delete an
    // open file (POSIX unlinks it); scope the sink so it closes before the on-disk checks and cleanup.
    std::vector<std::filesystem::path> kept;
    {
        rotating_sink rs{opts};
        const std::array<std::byte, 4> blob{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}};
        rs.write(blob);
        for(int i = 0; i < 4; ++i)
        {
            rs.rotate();
            rs.write(blob);
        }
        rs.flush();
        REQUIRE(rs.segments().size() == 2);
        kept.assign(rs.segments().begin(), rs.segments().end());
    }

    std::size_t files = 0;
    for(const auto &entry : std::filesystem::directory_iterator(dir))
        if(entry.is_regular_file())
            ++files;
    REQUIRE(files == 2);

    for(const std::filesystem::path &seg : kept)
        REQUIRE(std::filesystem::exists(seg));

    std::filesystem::remove_all(dir);
}

TEST_CASE("recording_host_sink rotating_sink two-segment capture decodes standalone", "[recording_host_sink][rotating]")
{
    const std::filesystem::path dir = unique_path("twoseg");
    std::filesystem::create_directories(dir);

    rotating_sink::options opts;
    opts.directory = dir;
    opts.basename  = "seg";

    const std::vector<std::byte> preamble_bytes = capture_two_segments(opts);

    const std::vector<std::filesystem::path> segs = sorted_segments(dir);
    REQUIRE(segs.size() == 2);

    REQUIRE_FALSE(preamble_bytes.empty());
    for(const std::filesystem::path &seg : segs)
    {
        const std::vector<std::byte> bytes = read_file(seg);
        const auto proj                    = read_projection_input(bytes);
        REQUIRE(proj.has_value());
        REQUIRE_FALSE(proj->records.empty());
    }

    const std::vector<std::byte> second = read_file(segs[1]);
    REQUIRE(second.size() >= preamble_bytes.size());
    REQUIRE(std::equal(preamble_bytes.begin(), preamble_bytes.end(), second.begin()));

    std::filesystem::remove_all(dir);
}
