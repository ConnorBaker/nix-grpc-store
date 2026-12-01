#pragma once
// Which failed calls the client retries and for how long, shared by the
// unary store calls, the Schedule stream and the NAR fetch streams.

#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include <grpcpp/support/status.h>

#include "executor.hh"
#include "retry-pause.hh"

namespace nixgrpc {

// TCP/DNS-level failures. TLS rejections are not here: retrying those only
// delays the error. gRPC words a connect timeout as "handshaker shutdown",
// with or without a "tcp " prefix, and that is no TLS problem either.
inline auto transportError(std::string_view msg) -> bool
{
    static constexpr auto needles = std::to_array<std::string_view>({
        "Connection refused",
        "Connection reset",
        "No route",
        "unreachable",
        "timed out",
        "handshaker shutdown",
        "DNS",
        "GOAWAY"});
    return std::ranges::any_of(needles, [&](std::string_view needle) -> bool { return msg.contains(needle); });
}

// TLS said no: a certificate was refused or the peer does not speak TLS.
// A peer that closes during the handshake without saying so ("Handshake
// read failed") is restarting, and not listed.
inline auto tlsRejected(std::string_view msg) -> bool
{
    static constexpr auto needles = std::to_array<std::string_view>({"andshake failed", "certificate"});
    return std::ranges::any_of(needles, [&](std::string_view needle) -> bool { return msg.contains(needle); });
}

// The detail when gRPC could not get the call's credentials, such as an
// unreadable token file. It reports that as UNAVAILABLE whatever our
// plugin answered, and no retry helps.
inline auto credentialsFailed(const grpc::Status & status) -> std::optional<std::string>
{
    static constexpr std::string_view prefix = "Getting metadata from plugin failed with error: ";
    auto const & msg = status.error_message();
    if (status.error_code() != grpc::StatusCode::UNAVAILABLE || !msg.starts_with(prefix)) {
        return std::nullopt;
    }
    return msg.substr(prefix.size());
}

// A worker or the balancer restarting under us, or not reachable right now.
// The daemon sends UNAVAILABLE only for that; TLS setup failures are config errors.
inline auto goneAway(const grpc::Status & status) -> bool
{
    auto const & msg = status.error_message();
    switch (status.error_code()) {
    case grpc::StatusCode::UNAVAILABLE:
        return !credentialsFailed(status) && (transportError(msg) || !tlsRejected(msg));
    case grpc::StatusCode::CANCELLED:
        // The daemon shut down before a handler took the call. gRPC words
        // that with no message or with a bare "CANCELLED", as it does our
        // own cancel: callers rule that out first.
        return msg.empty() || msg == "CANCELLED" || msg.contains("Cancelling all calls");
    default:
        return false;
    }
}

// The connection died under an open stream. Only callers that know what the
// stream already delivered can retry this safely.
inline auto streamBroken(const grpc::Status & status) -> bool
{
    return !credentialsFailed(status) && status.error_message().contains("Stream removed");
}

// A call the server had taken that broke or whose server left, as a worker
// leaving cuts the uploads it still serves ("Cancelling all calls"), as
// opposed to the server answering with an error. A failed publish is an
// answer, whatever the cache client's message after it quotes.
inline auto cutOff(const grpc::Status & status) -> bool
{
    return !status.error_message().contains("publish failed") && (streamBroken(status) || goneAway(status));
}

// The worker a build was assigned to does not hold it: the balancer could
// not connect to it, or it answered that it does not expect the drv (also
// from another worker, when the balancer routed past an unhealthy one).
inline auto notTaken(const grpc::Status & status) -> bool
{
    auto const & msg = status.error_message();
    switch (status.error_code()) {
    case grpc::StatusCode::FAILED_PRECONDITION:
        return true;
    case grpc::StatusCode::UNAVAILABLE:
        return msg.contains("connection failure") || msg.contains("connection timeout");
    default:
        return false;
    }
}

// How a BuildDerivation to the assigned worker that ended with `status`
// bounces its job (one buildAssigned bounces on).
inline auto bounceOf(const grpc::Status & status) -> exec::Bounce
{
    return {.refused = status.error_code() == grpc::StatusCode::UNAVAILABLE || notTaken(status),
            .left = notTaken(status) || goneAway(status)};
}

// What a call to the worker a build was assigned to may end with when that
// worker went away or would not take the call: the build goes to the
// scheduler again. The codes buildAssigned bounces a BuildDerivation on.
inline auto workerLeft(const grpc::Status & status) -> bool
{
    if (credentialsFailed(status)) {
        return false;
    }
    switch (status.error_code()) {
    case grpc::StatusCode::FAILED_PRECONDITION:
    case grpc::StatusCode::ABORTED:
    case grpc::StatusCode::UNAVAILABLE:
    case grpc::StatusCode::CANCELLED:
    case grpc::StatusCode::UNKNOWN:
    case grpc::StatusCode::INTERNAL:
        return true;
    default:
        return false;
    }
}

// Runs `upload`, the upload of a build's inputs to its assigned worker,
// which throws a `Failed` holding the call's `status` when the call fails.
// Returns the status of a failure by which the worker left (workerLeft), so
// the caller hands the build back as after the same answer to
// BuildDerivation, and OK after an upload that went through. Any other
// failure fails the build.
template<typename Failed, typename Upload>
auto uploadOrLeft(const Upload & upload) -> grpc::Status
{
    try {
        upload();
    } catch (const Failed & failed) {
        if (!workerLeft(failed.status)) {
            throw;
        }
        return failed.status;
    }
    return grpc::Status::OK;
}

// The pauses of one retry loop, under a deadline.
class Backoff
{
public:

    explicit Backoff(std::chrono::milliseconds budget)
        : deadline(std::chrono::steady_clock::now() + budget)
    {
    }

    // Whether one more pause still ends before the deadline.
    [[nodiscard]] auto exhausted() const -> bool
    {
        return std::chrono::steady_clock::now() + retryPause(retry) > deadline;
    }

    // The pause to sleep now.
    [[nodiscard]] auto next() -> std::chrono::milliseconds { return retryPause(retry++); }

private:
    std::chrono::steady_clock::time_point deadline;
    unsigned retry = 1;
};

struct RetryPolicy
{
    // Empty: never retry.
    std::function<bool(const grpc::Status &)> retryable;
    // Asked per call: the store allows more once the server has answered.
    std::function<std::chrono::milliseconds()> budget = [] -> std::chrono::milliseconds { return {}; };

    [[nodiscard]] auto shouldRetry(const grpc::Status & status, const Backoff & backoff) const -> bool
    {
        return !status.ok() && retryable && retryable(status) && !backoff.exhausted();
    }
};

// Calls `attempt` again while it fails with goneAway(), or is cut off after
// the server accepted the call (`attempt` sets its argument then), and
// returns the last status. `pause` waits before each retry. The
// budget runs from the first failure, not the call's start, so a long upload
// cut off late still gets all of it. The time of a later attempt that was
// accepted and then cut off does not count either. The pauses always count,
// so the retries end. `now` and `pause` are the caller's: tests have a clock.
template<typename Budget, typename Attempt, typename Now, typename Pause>
auto retryWithin(const Budget & budget, const Attempt & attempt, const Now & now, const Pause & pause)
    -> grpc::Status
{
    std::optional<std::chrono::steady_clock::time_point> deadline;
    for (unsigned retry = 1;; retry++) {
        bool accepted = false;
        auto const began = now();
        auto const status = attempt(accepted);
        bool const cut = accepted && cutOff(status);
        if (!goneAway(status) && !cut) {
            return status;
        }
        if (!deadline) {
            deadline = now() + budget();
        } else if (cut) {
            *deadline += now() - began;
        }
        if (now() + retryPause(retry) > *deadline) {
            return status;
        }
        pause(status, retryPause(retry));
    }
}

} // namespace nixgrpc
