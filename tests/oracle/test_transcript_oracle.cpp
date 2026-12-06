#include "oracle_policy.h"
#include "transcript_corpus.h"
#include "transcript_writer.h"
#include "transcript_corpus_relay.h"
#include "transcript_corpus_lifecycle.h"

#include <catch2/catch_test_macros.hpp>

#include <ios>
#include <cstdlib>
#include <fstream>

using namespace oracle;

namespace {

void run_corpus(transcript_writer &out)
{
    test_clock::reset();
    {
        pair_net n{out};
        run_establish(n, out);
        run_pubsub(n, out);
        run_request_response(n, out);
        run_late_join(n, out);
        run_close_reconnect(n, out);
    }
    run_relay(out);
}

// The comparison against a recorded transcript belongs to the caller that set the path: the transcript is
// deterministic per toolchain and machine, not across them, so no golden copy lives here.
void emit_on_request(const transcript_writer &out)
{
    const char *path = std::getenv("PLEXUS_TRANSCRIPT_OUT");
    if(path == nullptr)
        return;
    std::ofstream file{path, std::ios::binary | std::ios::trunc};
    file << out.text();
    REQUIRE(file.good());
}

}

TEST_CASE("transcript oracle: two runs of the corpus on the virtual clock write one transcript", "[oracle][transcript]")
{
    transcript_writer first;
    run_corpus(first);
    transcript_writer second;
    run_corpus(second);

    REQUIRE(first.lines() > 0);
    REQUIRE(first.text() == second.text());
    emit_on_request(first);
}
