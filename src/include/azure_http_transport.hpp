#pragma once

#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/optional_ptr.hpp"

#include <azure/core/http/transport.hpp>
#include <memory>
#include <string>

namespace duckdb {

struct AzureProxyOptions {
	std::string proxy;
	std::string username;
	std::string password;
};

//! Creates a transport that sends the requests of the Azure SDK through the HTTPUtil of the opener's database, so that
//! they get the same connection handling as any other HTTP request of that database. The transport borrows the
//! database.
std::shared_ptr<Azure::Core::Http::HttpTransport> CreateHTTPUtilTransport(optional_ptr<FileOpener> opener,
                                                                          const AzureProxyOptions &proxy_options);

} // namespace duckdb
