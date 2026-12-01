// Which failures the client retries, and the backoff under a deadline.

#include <cassert>
#include <future>
#include <string>
#include <chrono>

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/support/status.h>

#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"
#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

// Messages as seen in nixbot build logs.
void classifiesFarmErrors()
{
    assert(nixgrpc::goneAway(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: handshaker shutdown")));
    assert(nixgrpc::goneAway(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: tcp handshaker shutdown")));
    assert(nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                         "ipv4:65.21.215.17:50051: connection attempt timed out before "
                                         "receiving SETTINGS frame")));
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:65.21.215.17:50051: Ssl handshake failed: certificate verify failed")));
    // The peer took the connection and closed it before it spoke TLS.
    assert(nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNAVAILABLE: "
                                         "ipv4:127.0.0.1:41288: Handshake read failed (Socket closed)")));
    // The peer does not speak TLS, or refuses us with a TLS alert.
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:127.0.0.1:41916: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                                          "SSL_ERROR_SSL: error:0A00010B:SSL routines::wrong version number")));
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:127.0.0.1:42678: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                                          "SSL_ERROR_SSL: error:0A000410:SSL routines::ssl/tls alert handshake failure")));
    assert(!nixgrpc::goneAway({grpc::StatusCode::PERMISSION_DENIED, "Connection reset"}));
    // Whatever the daemon says with UNAVAILABLE is worth a retry.
    assert(nixgrpc::goneAway(unavailable("publish failed: niks3 push exited with 1")));
    assert(nixgrpc::goneAway(unavailable("no healthy upstream")));
    // gRPC's words for a token file that cannot be read. Its text may hold any path.
    assert(!nixgrpc::goneAway(unavailable("Getting metadata from plugin failed with error: reading token file: error: "
                                          "opening file \"/run/unreachable/token\": No such file or directory")));
    // A call that reached a daemon as it exited idle, before any handler took it.
    assert(nixgrpc::goneAway({grpc::StatusCode::CANCELLED, ""}));
    assert(!nixgrpc::goneAway({grpc::StatusCode::CANCELLED, "Cancelled by build hook"}));
    assert(nixgrpc::streamBroken({grpc::StatusCode::UNKNOWN, "Stream removed (Socket closed)"}));
    assert(!nixgrpc::streamBroken(unavailable("Getting metadata from plugin failed with error: token file '/run/Stream removed/token' is empty or multi-line")));
}

// A server on which no handler ever takes QueryValidPaths.
class StoreInfoOnly final : public nix::remote::NixRemote::WithAsyncMethod_QueryValidPaths<nix::remote::NixRemote::Service>
{
public:
    auto StoreInfo(grpc::ServerContext * /*ctx*/, const nix::remote::StoreInfoRequest * /*request*/,
                   nix::remote::StoreInfoReply * /*reply*/) -> grpc::Status override
    {
        return grpc::Status::OK;
    }
};

// A daemon that exits idle or is stopped calls Shutdown(). A call that had
// arrived but that no handler had taken yet never ran, so it is retried.
void retriesACallNoHandlerTookAtShutdown()
{
    StoreInfoOnly service;
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    auto const queue = builder.AddCompletionQueue();
    auto const server = builder.BuildAndStart();
    assert(server);
    auto const stub = nix::remote::NixRemote::NewStub(
        grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));
    grpc::ClientContext ctx;
    nix::remote::QueryValidPathsRequest const request;
    nix::remote::QueryValidPathsReply reply;
    std::promise<grpc::Status> ended;
    stub->async()->QueryValidPaths(&ctx, &request, &reply,
                                   [&ended](const grpc::Status & status) -> void { ended.set_value(status); });
    // Same connection, so the server has the query once it answers this.
    grpc::ClientContext infoCtx;
    nix::remote::StoreInfoReply info;
    assert(stub->StoreInfo(&infoCtx, nix::remote::StoreInfoRequest{}, &info).ok());

    server->Shutdown();
    auto const status = ended.get_future().get();
    assert(status.error_code() == grpc::StatusCode::CANCELLED);
    assert(nixgrpc::goneAway(status));

    queue->Shutdown();
    void * tag = nullptr;
    bool okay = false;
    while (queue->Next(&tag, &okay)) {
    }
}

constexpr std::chrono::seconds budget{10};
constexpr std::chrono::seconds each{12};
// Ends a loop that would not end.
constexpr int most = 100;

// The attempts retryWithin() makes on this test's own clock when every
// attempt takes `each` and fails with `failure`. `accepts`: the server
// accepted each.
auto attemptsMade(bool accepts, const grpc::Status & failure) -> int
{
    std::chrono::steady_clock::time_point clock;
    int made = 0;
    auto const last = nixgrpc::retryWithin(
        [] -> std::chrono::milliseconds { return budget; },
        [&](bool & accepted) -> grpc::Status {
            accepted = accepts;
            clock += each;
            return ++made < most ? failure : grpc::Status::OK;
        },
        [&] -> std::chrono::steady_clock::time_point { return clock; },
        [&](const grpc::Status & /*failed*/, std::chrono::milliseconds pause) -> void { clock += pause; });
    // What it gave up with is what the caller reports.
    assert(last.error_code() == failure.error_code() && last.error_message() == failure.error_message());
    return made;
}

void retriesEndWithinTheBudget()
{
    // A cut behind a proxy, once the server's headers are out.
    grpc::Status const cut{grpc::StatusCode::INTERNAL, "Stream removed (RST_STREAM)"};
    // Accepted and cut off every time: the attempts' own time never counts,
    // the pauses do, and 0.5 + 1 + 2 + 4 s fit in 10 s where 4 s more do not.
    assert(attemptsMade(true, cut) == 5);
    // What the server answers counts as before, a failed publish too.
    assert(attemptsMade(true, unavailable("publish failed: niks3 push exited with 1")) == 2);
    // A stream that broke before the server accepted is not retried.
    assert(attemptsMade(false, cut) == 1);
}

} // namespace

auto main() -> int
try {
    classifiesFarmErrors();
    retriesACallNoHandlerTookAtShutdown();
    retriesEndWithinTheBudget();
    return 0;
} catch (...) {
    return 1;
}
