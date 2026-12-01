#pragma once
// What the end of a call to the assigned worker means for its build
// (build.cc buildAssigned).

#include <grpcpp/client_context.h>
#include <grpcpp/support/status.h>

#include "build-answer.hh"
#include "executor.hh"
#include "retry.hh"

namespace nixgrpc {

// The stream to the worker broke under the call, whatever code gRPC gives
// that (UNKNOWN, INTERNAL, or UNAVAILABLE "Stream removed", as when the
// keepalive pings go unanswered), or the worker shut down under it
// (CANCELLED): the build may go on there, and the scheduler sends us back
// to it. Or another call already builds the drv (ABORTED), and the
// scheduler sends us there. `answered`: the worker's handler returned the
// status (build-answer.hh), so the stream did not break under the call,
// whatever its message quotes; a worker that predates the mark never says,
// and its "publish failed: ..." quotes its own upload's broken stream.
inline auto buildGoesOn(const grpc::Status & status, bool answered) -> bool
{
    switch (status.error_code()) {
    case grpc::StatusCode::ABORTED:
        return true;
    case grpc::StatusCode::CANCELLED:
    case grpc::StatusCode::UNKNOWN:
    case grpc::StatusCode::INTERNAL:
        return !answered;
    case grpc::StatusCode::UNAVAILABLE:
        return !answered && streamBroken(status) && !status.error_message().contains("publish failed");
    default:
        return false;
    }
}

// A build call to the assigned worker that ended without a result.
using Bounce = exec::Bounce;

// How the call with context `ctx` that ended with `status` bounces;
// `logged`: the worker sent the build's log on it. Whether the worker left
// (a first such bounce per worker is free) is read off the status alone
// (retry.hh bounceOf).
inline auto bounceOf(const grpc::Status & status, const grpc::ClientContext & ctx, bool logged) -> Bounce
{
    auto const why = bounceOf(status);
    if (buildGoesOn(status, answered(ctx))) {
        return {.left = why.left, .cut = true, .took = logged};
    }
    return why;
}

} // namespace nixgrpc
