/*
 * load the disposable certificate files used by the transport test
 * processes. the test runner generates these files before starting compose.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TEST_TLS_MATERIAL_HPP
#define PATCHBAY_TEST_TLS_MATERIAL_HPP

#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>

#include "peer_tls.hpp"

namespace patchbay::transport::test {

/* read one fixture file and fail if the runner did not provide it. */
[[nodiscard]] inline std::string read_pem(const std::filesystem::path& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file) {
        throw std::runtime_error("cannot read " + path.string( ));
    }
    return {std::istreambuf_iterator<char>(file),
            std::istreambuf_iterator<char>( )};
}

/* load the root bundle and the two files belonging to one identity. */
[[nodiscard]] inline PeerTlsMaterial read_tls_material(
    const std::filesystem::path& roots, const std::filesystem::path& identity) {
    auto key   = identity;
    auto chain = identity;
    return {
        .trusted_roots     = read_pem(roots),
        .private_key       = read_pem(key.replace_extension(".key")),
        .certificate_chain = read_pem(chain.replace_extension(".crt")),
    };
}

}  // namespace patchbay::transport::test

#endif
