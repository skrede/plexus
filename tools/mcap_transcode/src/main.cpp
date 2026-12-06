#include "plexus/tools/flat_to_mcap.h"

#include <span>
#include <vector>
#include <cstddef>
#include <fstream>
#include <iostream>
#include <iterator>
#include <filesystem>
#include <string_view>

namespace {

std::vector<std::byte> slurp(const std::filesystem::path &path, bool &ok)
{
    std::ifstream in{path, std::ios::binary};
    if(!in)
    {
        ok = false;
        return {};
    }
    std::vector<char> raw{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
    std::vector<std::byte> bytes(raw.size());
    for(std::size_t i = 0; i < raw.size(); ++i)
        bytes[i] = static_cast<std::byte>(raw[i]);
    ok = true;
    return bytes;
}

void report(std::string_view out_path, const plexus::tools::transcode_result &result)
{
    std::cout << "wrote " << out_path << ": " << result.messages << " messages across " << result.channels << " channels (" << result.schemas << " schemas); recovered "
              << result.recovered << " records";
    if(result.trailing_partial_dropped)
        std::cout << ", trailing partial dropped";
    if(result.corruption_skipped)
        std::cout << ", corruption skipped";
    std::cout << '\n';
}

int transcode(std::string_view in_path, std::string_view out_path)
{
    bool read_ok    = false;
    const auto flat = slurp(in_path, read_ok);
    if(!read_ok)
    {
        std::cerr << "error: cannot read flat capture: " << in_path << '\n';
        return 1;
    }

    const auto result = plexus::tools::flat_to_mcap(flat, out_path, plexus::tools::schema_provider{}, plexus::tools::well_known_schema_translator());
    if(!result.ok)
    {
        std::cerr << "error: " << result.error << '\n';
        return 1;
    }

    report(out_path, result);
    return 0;
}

}

int main(int argc, char **argv)
{
    if(argc != 3)
    {
        std::cerr << "usage: " << (argc > 0 ? argv[0] : "mcap_transcode") << " <capture.plxr> <out.mcap>\n";
        return 2;
    }
    return transcode(argv[1], argv[2]);
}
