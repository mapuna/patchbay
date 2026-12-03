/*
 * define the operations the host implements with its upstream protocol
 * client. acquire starts an authorized open, retire starts or reconciles
 * its closure, and inspect reports the state of the specified attempt.
 * each call returns an observation. a repeated acquire reports the outcome
 * of the original open, including an unknown outcome if necessary.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SOURCE_ACQUISITION_HPP
#define PATCHBAY_SOURCE_ACQUISITION_HPP

#include <patchbay/upstream_attempt.hpp>
#include <patchbay/upstream_observation.hpp>

namespace patchbay {

/* the host implements these operations using its source protocol client. */
class SourceAcquisitionAdapter {
public:
    virtual ~SourceAcquisitionAdapter( ) = default;

    SourceAcquisitionAdapter(const SourceAcquisitionAdapter&) = delete;
    SourceAcquisitionAdapter& operator=(const SourceAcquisitionAdapter&) =
        delete;
    SourceAcquisitionAdapter(SourceAcquisitionAdapter&&)            = delete;
    SourceAcquisitionAdapter& operator=(SourceAcquisitionAdapter&&) = delete;

    /*
     * the caller dispatches a currently authorized attempt. on repeat
     * delivery, report the outcome of the original open or report it unknown.
     */
    [[nodiscard]] virtual UpstreamObservation acquire(
        const UpstreamAttempt& attempt) = 0;

    /*
     * start or reconcile retirement of this attempt. a delayed retirement
     * request still refers to the original session.
     */
    [[nodiscard]] virtual UpstreamObservation retire(
        const UpstreamAttempt& attempt) = 0;

    /* observe the specified attempt, including an attempt by a former owner. */
    [[nodiscard]] virtual UpstreamObservation inspect_attempt(
        const UpstreamAttempt& attempt) = 0;

protected:
    SourceAcquisitionAdapter( ) = default;
};

}  // namespace patchbay

#endif
