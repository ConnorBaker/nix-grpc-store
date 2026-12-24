// Which failures the client retries, and the backoff under a deadline.

#include <cassert>
#include <chrono>
#include <cstdint>
#include <exception>
#include <future>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/support/status.h>

#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"
#include "bounce.hh"
#include "executor.hh"
#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

// A BuildDerivation that fails on our own credentials fails the build at
// once (buildAssigned), as no other worker takes them either; a worker's
// UNAVAILABLE hands the build back, and an error it answers fails it.
void aBuildOnOurOwnCredentialsFails()
{
    assert(nixgrpc::workerLeft(unavailable("no healthy upstream")));
    assert(!nixgrpc::workerLeft(unavailable("Getting metadata from plugin failed with error: reading token file")));
    assert(!nixgrpc::workerLeft({grpc::StatusCode::NOT_FOUND, "missing: a.drv"}));
}

// A worker that left or did not take the build: `refused` names the
// placement in the next Want, so the scheduler places the drv elsewhere;
// `left` makes the first such bounce per worker free (Executor::bounced).
void readsABounce()
{
    // Unmarked (build-answer.hh), as gRPC ends a call it cut off.
    auto const bounceOf = [](const grpc::Status & status) -> nixgrpc::exec::Bounce {
        return nixgrpc::bounceOf(status, false);
    };
    auto const reach = bounceOf(
        unavailable("upstream connect error or disconnect/reset before headers. reset reason: connection failure"));
    assert(reach.refused && reach.left);
    // The balancer routed past the unhealthy worker to one that does not
    // expect the drv.
    auto const notHere = bounceOf({grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here: a.drv"});
    assert(notHere.refused && notHere.left);
    // Not reached although its words read like TLS.
    auto const tls = bounceOf(unavailable("upstream connect error or disconnect/reset before headers. reset "
                                          "reason: connection failure, transport failure reason: TLS error: "
                                          "Ssl handshake failed"));
    assert(tls.left);
    auto const shutdown = bounceOf({grpc::StatusCode::CANCELLED, "Cancelling all calls"});
    assert(!shutdown.refused && shutdown.left);
    auto const cut = bounceOf({grpc::StatusCode::UNKNOWN, "Stream removed"});
    assert(!cut.refused && !cut.left);
}

// What a bounce means for its job, from how the call to the assigned worker
// ended (bounce.hh, as build.cc reads it): whether the client follows the
// build on (`held`) or cancels it unless it wants the job again at once
// (Executor::bounced).
void classifiesBounces()
{
    // Unmarked (build-answer.hh): gRPC ended the call, or a worker that
    // predates the mark answered.
    auto const bounceOf = [](const grpc::Status & status) -> nixgrpc::exec::Bounce {
        return nixgrpc::bounceOf(status, false);
    };
    // A stream that broke mid-build, in each code gRPC gives it: the worker
    // builds on.
    assert(bounceOf({grpc::StatusCode::UNKNOWN, "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))"}).held);
    assert(bounceOf({grpc::StatusCode::INTERNAL, "Received RST_STREAM with error code 2"}).held);
    assert(bounceOf(unavailable("Stream removed (ping timeout)")).held);
    assert(bounceOf(unavailable("Stream removed (recvmsg:Connection timed out (110))")).held);
    // The worker shut down or handed over under the call.
    assert(bounceOf({grpc::StatusCode::CANCELLED, "Cancelling all calls"}).held);
    // Another call builds it.
    assert(bounceOf({grpc::StatusCode::ABORTED, "superseded, another worker was already building this"}).held);
    // The worker gave the build back, as main.cc answers.
    for (auto const * msg :
         {"worker shutting down: draining", "out of space: cannot add path: No space left on device",
          "local nix-daemon connection lost: error", "transient failure",
          "the build this call attached to did not finish, retry",
          "node: publish failed: niks3 push: Stream removed"}) {
        assert(!bounceOf(unavailable(msg)).held);
        assert(!bounceOf(unavailable(msg)).refused);
    }
    // An input it could not get, unnamed, or a call it did not expect.
    assert(!bounceOf({grpc::StatusCode::FAILED_PRECONDITION, "node: input not substitutable: error"}).held);
    assert(bounceOf({grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here: x.drv"}).refused);
    // Never reached.
    auto const unreached = bounceOf(unavailable("failed to connect to all addresses; last error: UNAVAILABLE: "
                                                "ipv4:127.0.0.1:50051: connection failure"));
    assert(unreached.refused && !unreached.held);
    // Never both, whatever words gRPC puts together.
    auto const both = bounceOf(unavailable("Stream removed (connection failure)"));
    assert(both.refused && !both.held);
    // An input recovered (Run::recover): uploaded again, or still missing.
    assert(!nixgrpc::inputGivenBack().held);
    // Marked: the worker's own answer, whatever its message quotes. A worker
    // shutting down that wraps a gRPC error, a build's log in a transient
    // failure, a handler's error, in each code gRPC also ends a cut-off call
    // with: given back. Unmarked, their text reads as a broken stream.
    for (auto const & answer :
         {unavailable("node: worker shutting down: cannot fetch: Stream removed"),
          unavailable("node: builder for '/nix/store/x.drv' failed; last 1 log lines:\n> Stream removed"),
          grpc::Status{grpc::StatusCode::INTERNAL, "node: Received RST_STREAM with error code 2"},
          grpc::Status{grpc::StatusCode::UNKNOWN, "node: Stream removed"},
          grpc::Status{grpc::StatusCode::CANCELLED, "Cancelling all calls"}}) {
        assert(!nixgrpc::bounceOf(answer, true).held);
        assert(bounceOf(answer).held);
    }
    // Another call builds it, said by the worker.
    assert(nixgrpc::bounceOf({grpc::StatusCode::ABORTED, "superseded, another worker was already building this"}, true)
               .held);
}

// What GrpcStatusError is to the store: a failed call that keeps its status.
struct Failed : std::exception
{
    grpc::Status status;
    explicit Failed(grpc::Status status)
        : status(std::move(status))
    {
    }
};

// An upload to the assigned worker that fails as BuildDerivation's call does
// when the worker leaves hands the build back (buildAssigned, Run::recover);
// any other failure, and a token that cannot be read, fail the build.
void anUploadTheWorkerLeftHandsTheBuildBack()
{
    // The status uploadOrLeft returns, or nothing if the failure got through.
    auto const upload = [](const grpc::Status & fails) -> std::optional<grpc::Status> {
        try {
            return nixgrpc::uploadOrLeft<Failed>([&] -> void {
                if (!fails.ok()) {
                    throw Failed(fails);
                }
            });
        } catch (const Failed &) {
            return std::nullopt;
        }
    };
    auto const went = upload(grpc::Status::OK);
    assert(went && went->ok());
    for (auto const code :
         {grpc::StatusCode::FAILED_PRECONDITION,
          grpc::StatusCode::ABORTED,
          grpc::StatusCode::UNAVAILABLE,
          grpc::StatusCode::CANCELLED,
          grpc::StatusCode::UNKNOWN,
          grpc::StatusCode::INTERNAL}) {
        auto const left = upload({code, "x"});
        assert(left && left->error_code() == code);
    }
    for (auto const code :
         {grpc::StatusCode::NOT_FOUND,
          grpc::StatusCode::PERMISSION_DENIED,
          grpc::StatusCode::UNAUTHENTICATED,
          grpc::StatusCode::INVALID_ARGUMENT,
          grpc::StatusCode::RESOURCE_EXHAUSTED}) {
        assert(!upload({code, "x"}));
    }
    assert(!upload(unavailable("Getting metadata from plugin failed with error: reading token file")));
    // No build started there: none goes on, whatever the words.
    auto const bounce = nixgrpc::uploadBounce({grpc::StatusCode::INTERNAL, "Stream removed (RST_STREAM)"});
    assert(bounce.left && !bounce.held && !bounce.refused);
    // The worker's answer: it did not leave.
    auto const answer = nixgrpc::uploadBounce({grpc::StatusCode::INTERNAL, "cannot add path: lacks a signature"});
    assert(!answer.left && !answer.held && !answer.refused);
}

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
    assert(nixgrpc::goneAway({grpc::StatusCode::CANCELLED, "Cancelled by build hook"}));
    assert(nixgrpc::streamBroken({grpc::StatusCode::UNKNOWN, "Stream removed (Socket closed)"}));
    assert(!nixgrpc::streamBroken(unavailable("Getting metadata from plugin failed with error: token file '/run/Stream removed/token' is empty or multi-line")));
}

// What the store calls and FetchNars retry. Schedule asks none of these:
// schedulerGone (build.cc) reconnects on any UNAVAILABLE, UNKNOWN or
// INTERNAL but a TLS failure.
void classifiesWhatAWorkerAnswersApartFromCutOffs()
{
    // As a call ends once the client's own pings go unanswered: a store
    // query tries again.
    assert(nixgrpc::goneAway(unavailable("Stream removed (ping timeout)")));
    // The same once gRPC arms its keepalive timeout, which 1.84 never does
    // (writing.cc:797-801, chttp2_transport.cc:2059-2060).
    assert(nixgrpc::goneAway(unavailable("Stream removed (keepalive timeout)")));
    // When the ping's packets are lost, the kernel drops the connection
    // (TCP_USER_TIMEOUT) and the call ends with the socket's error, as gRPC
    // 1.84.0 ended it in a partition that dropped packets; "sendmsg: ..."
    // when a write gets the error first (posix_endpoint.cc:372-375, 1056).
    assert(nixgrpc::goneAway(unavailable("Stream removed (recvmsg:Connection timed out (110))")));
    // A TLS rejection while connecting is no broken stream.
    assert(!nixgrpc::streamBroken(unavailable("failed to connect to all addresses; last error: UNAVAILABLE: "
                                              "ipv4:127.0.0.1:50051: Socket closed")));
    // Only "Stream removed" says a stream broke, in any code.
    assert(!nixgrpc::streamBroken({grpc::StatusCode::INTERNAL, "Received RST_STREAM with error code 2"}));
    assert(!nixgrpc::streamBroken({grpc::StatusCode::UNKNOWN, "Socket closed"}));
}

// A store query stuck on the server the way the daemon's are when nix does
// not answer: nothing but the test lets it return.
class StuckQuery final : public nix::remote::NixRemote::Service
{
public:
    auto QueryValidPaths(grpc::ServerContext * /*ctx*/, const nix::remote::QueryValidPathsRequest * /*request*/,
                         nix::remote::QueryValidPathsReply * /*reply*/) -> grpc::Status override
    {
        arrived.count_down();
        released.wait();
        return grpc::Status::OK;
    }

    void waitArrived() { arrived.wait(); }
    void release() { released.count_down(); }

private:
    std::latch arrived{1};
    std::latch released{1};
};

// nix-grpc-daemon gives the calls it still serves this long once it stops.
constexpr std::chrono::milliseconds shutdownGrace{100};

// What the client gets from a server that stops while a call of its own is
// stuck in a handler: the server's real answer, not one written down here.
auto callCutOffByAStoppingServer() -> grpc::Status
{
    StuckQuery service;
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    assert(server);
    auto const stub = nix::remote::NixRemote::NewStub(
        grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));

    grpc::Status status;
    std::jthread client([&] -> void {
        grpc::ClientContext ctx;
        nix::remote::QueryValidPathsRequest const request;
        nix::remote::QueryValidPathsReply reply;
        status = stub->QueryValidPaths(&ctx, request, &reply);
    });
    service.waitArrived();
    // As the daemon stops. Shutdown() returns only once the stuck handler has.
    std::jthread stop([&] -> void { server->Shutdown(std::chrono::system_clock::now() + shutdownGrace); });
    client.join();
    service.release();
    stop.join();
    return status;
}

// A worker leaving the farm cuts off the store calls it still serves.
// The client must try again, on another worker, instead of failing.
void callCutOffByALeavingWorkerIsRetried()
{
    constexpr int rounds = 5;
    for (int i = 0; i < rounds; ++i) {
        auto const status = callCutOffByAStoppingServer();
        std::cerr << "cut off: " << status.error_code() << " " << status.error_message() << '\n';
        // The leaving-worker case itself, not some other way the call failed.
        assert(status.error_code() == grpc::StatusCode::UNAVAILABLE);
        assert(status.error_message().contains("Cancelling all calls"));
        assert(nixgrpc::goneAway(status));
    }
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

struct HeldQuery
{
    StoreInfoOnly service;
    std::unique_ptr<grpc::ServerCompletionQueue> queue;
    std::unique_ptr<grpc::Server> server;
    std::unique_ptr<nix::remote::NixRemote::Stub> stub;
    grpc::ClientContext ctx;
    nix::remote::QueryValidPathsRequest request;
    nix::remote::QueryValidPathsReply reply;
    std::promise<grpc::Status> ended;

    // Returns once the server has the query.
    HeldQuery()
    {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&service);
        queue = builder.AddCompletionQueue();
        server = builder.BuildAndStart();
        assert(server);
        stub = nix::remote::NixRemote::NewStub(
            grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));
        stub->async()->QueryValidPaths(&ctx, &request, &reply,
                                       [this](const grpc::Status & status) -> void { ended.set_value(status); });
        // Same connection, so the server has the query once it answers this.
        grpc::ClientContext infoCtx;
        nix::remote::StoreInfoReply info;
        assert(stub->StoreInfo(&infoCtx, nix::remote::StoreInfoRequest{}, &info).ok());
    }

    HeldQuery(const HeldQuery &) = delete;
    HeldQuery(HeldQuery &&) = delete;
    auto operator=(const HeldQuery &) -> HeldQuery & = delete;
    auto operator=(HeldQuery &&) -> HeldQuery & = delete;

    ~HeldQuery()
    {
        server->Shutdown();
        queue->Shutdown();
        void * tag = nullptr;
        bool okay = false;
        while (queue->Next(&tag, &okay)) {
        }
    }

    auto status() -> grpc::Status { return ended.get_future().get(); }
};

// A daemon that exits idle or is stopped calls Shutdown(). A call that had
// arrived but that no handler had taken yet never ran, so it is retried.
void retriesACallNoHandlerTookAtShutdown()
{
    HeldQuery held;
    held.server->Shutdown();
    auto const status = held.status();
    assert(status.error_code() == grpc::StatusCode::CANCELLED);
    assert(nixgrpc::goneAway(status));
}

// Our own cancel reads the same, so goneAway() takes it for one too: each
// caller rules it out first.
void ownCancelReadsAsGoneAway()
{
    HeldQuery held;
    held.ctx.TryCancel();
    auto const status = held.status();
    assert(status.error_code() == grpc::StatusCode::CANCELLED && status.error_message() == "CANCELLED");
    assert(nixgrpc::goneAway(status));
}

// How the calls of a test end: before the server took them, cut under it, or
// by its answer.
enum class Ends : std::uint8_t { untaken, cut, answered };

// The attempts retryWithin() makes under `budget` when each fails with
// `failure`, the second after `second`. The pauses count, and are not slept.
auto attemptsMade(std::chrono::milliseconds budget, Ends ends, const grpc::Status & failure,
                  std::chrono::milliseconds second = {}) -> int
{
    constexpr int most = 100; // ends a loop that would not end
    int made = 0;
    nixgrpc::Backoff backoff([&] -> std::chrono::milliseconds { return budget; });
    auto const last = nixgrpc::retryWithin(
        backoff,
        [&](bool & accepted, bool & answered) -> grpc::Status {
            accepted = ends != Ends::untaken;
            answered = ends == Ends::answered;
            if (++made == 2) {
                std::this_thread::sleep_for(second);
            }
            return made < most ? failure : grpc::Status::OK;
        },
        [](const grpc::Status & /*failed*/, std::chrono::milliseconds /*pause*/) -> void {});
    // What it gave up with is what the caller reports.
    assert(last.error_code() == failure.error_code() && last.error_message() == failure.error_message());
    return made;
}

void retriesEndWithinTheBudget()
{
    using std::chrono::milliseconds;
    // Room for the pauses of 0.5 and 1 s, not for the third of 2 s.
    constexpr milliseconds budget{1800};
    constexpr milliseconds longCut{1200};
    // A cut behind a proxy, once the server's headers are out, in any words.
    grpc::Status const cut{grpc::StatusCode::INTERNAL, "Received RST_STREAM with error code 2"};
    assert(attemptsMade(budget, Ends::cut, cut) == 3);
    // The time of the longest cut does not count, or the second pause would not fit.
    assert(attemptsMade(budget, Ends::cut, cut, longCut) == 3);
    // The same words as the server's answer: not retried.
    assert(attemptsMade(budget, Ends::answered, cut) == 1);
    // An answer worth a retry counts in full, whatever it quotes.
    auto const published = unavailable("node: publish failed: niks3 push: Stream removed");
    assert(attemptsMade(budget, Ends::answered, published) == 3);
    assert(attemptsMade(budget, Ends::answered, published, longCut) == 2);
    // A stream that broke before the server accepted is not retried.
    assert(attemptsMade(budget, Ends::untaken, cut) == 1);
}

// Which ends of a build call leave the build going on at the worker
// (bounce.hh), unmarked as gRPC ends a call it cut off, and marked as the
// worker marks its own answers (build-answer.hh).
void tellsACutFromAnAnswer()
{
    // A stream that broke mid-build, in each code gRPC gives it.
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::UNKNOWN, "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))"}, false));
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::INTERNAL, "Received RST_STREAM with error code 2"}, false));
    // The client's keepalive pings went unanswered, or the kernel dropped
    // the connection whose packets were lost.
    assert(nixgrpc::buildGoesOn(unavailable("Stream removed (ping timeout)"), false));
    assert(nixgrpc::buildGoesOn(unavailable("Stream removed (recvmsg:Connection timed out (110))"), false));
    // The worker shut down under the call; another call builds the drv.
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::CANCELLED, "Cancelling all calls"}, false));
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::ABORTED, "superseded"}, true));
    // Not reached, or not built there.
    assert(!nixgrpc::buildGoesOn(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                             "ipv4:127.0.0.1:50051: connection failure"), false));
    assert(!nixgrpc::buildGoesOn({grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here"}, true));
    // Whatever words gRPC puts together: a worker never reached holds nothing.
    assert(!nixgrpc::buildGoesOn(unavailable("Stream removed (connection failure)"), false));
    // A worker that predates the mark, whose own upload's stream broke
    // (main.cc's "publish failed: ..."): its answer, not a cut.
    assert(!nixgrpc::buildGoesOn(unavailable("node: publish failed: niks3 push: Stream removed"), false));
    // The worker's own answers in the codes a cut also ends with, whatever
    // they quote: the build ended there.
    for (auto const & answer :
         {unavailable("node: worker shutting down: cannot fetch: Stream removed"),
          grpc::Status{grpc::StatusCode::INTERNAL, "node: corrupt shared result"},
          grpc::Status{grpc::StatusCode::UNKNOWN, "node: Stream removed"},
          grpc::Status{grpc::StatusCode::CANCELLED, "Cancelling all calls"}}) {
        assert(!nixgrpc::buildGoesOn(answer, true));
    }
}

// The store's retry budget is restart-grace once the server was reached
// (store.hh retryBudget): an accepted call that then broke reached it.
void anAcceptedCallReachedTheServer()
{
    grpc::Status const cut{grpc::StatusCode::INTERNAL, "Stream removed (RST_STREAM)"};
    assert(nixgrpc::reached(grpc::Status::OK, false));
    assert(nixgrpc::reached(cut, true));
    assert(!nixgrpc::reached(cut, false));
}

// Of the attempts cut off once the budget runs the longest does not count,
// until there is progress. The budget is an hour in the past, so that hours
// decide and not the clock.
void theLongestRepeatIsFree()
{
    using std::chrono::hours;
    nixgrpc::Backoff backoff([] -> std::chrono::milliseconds { return hours{-1}; });
    backoff.exclude(hours{4}); // the budget does not run yet
    assert(backoff.exhausted());
    backoff.exclude(hours{1});
    backoff.exclude(hours{1});
    assert(backoff.exhausted());
    backoff.exclude(hours{2});
    assert(!backoff.exhausted());
    backoff.renew();
    assert(backoff.exhausted());
    backoff.exclude(hours{2});
    assert(!backoff.exhausted());
}

} // namespace

auto main() -> int
try {
    aBuildOnOurOwnCredentialsFails();
    readsABounce();
    classifiesBounces();
    anUploadTheWorkerLeftHandsTheBuildBack();
    classifiesFarmErrors();
    classifiesWhatAWorkerAnswersApartFromCutOffs();
    callCutOffByALeavingWorkerIsRetried();
    retriesACallNoHandlerTookAtShutdown();
    retriesEndWithinTheBudget();
    theLongestRepeatIsFree();
    ownCancelReadsAsGoneAway();
    tellsACutFromAnAnswer();
    anAcceptedCallReachedTheServer();
    return 0;
} catch (...) {
    return 1;
}
