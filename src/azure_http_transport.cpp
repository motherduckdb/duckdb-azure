#include "azure_http_transport.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/http/http_transport_manager.hpp"
#include "duckdb/main/http/http_util.hpp"

#include <algorithm>
#include <azure/core/context.hpp>
#include <azure/core/http/http.hpp>
#include <azure/core/io/body_stream.hpp>
#include <chrono>
#include <cstring>
#include <vector>

namespace duckdb {

using Azure::Core::Http::HttpMethod;

namespace {

//! A response body that owns its bytes, unlike the SDK's MemoryBodyStream
class OwningBodyStream : public Azure::Core::IO::BodyStream {
public:
	explicit OwningBodyStream(std::vector<uint8_t> data_p) : data(std::move(data_p)) {
	}

	int64_t Length() const override {
		return static_cast<int64_t>(data.size());
	}
	void Rewind() override {
		offset = 0;
	}

private:
	size_t OnRead(uint8_t *buffer, size_t count, const Azure::Core::Context &) override {
		const auto length = std::min(count, data.size() - offset);
		if (length > 0) {
			memcpy(buffer, data.data() + offset, length);
		}
		offset += length;
		return length;
	}

private:
	const std::vector<uint8_t> data;
	size_t offset = 0;
};

class HTTPUtilTransport : public Azure::Core::Http::HttpTransport {
public:
	HTTPUtilTransport(DatabaseInstance &db_p, optional_ptr<FileOpener> opener, AzureProxyOptions proxy_options_p)
	    : db(db_p), proxy_options(std::move(proxy_options_p)),
	      session(db_p.config.GetHTTPTransportManager().CreateSession(opener, nullptr)) {
		auto &params = session.Parameters();
		Configure(params);
		// The SDK sends requests from several threads. Creating a client makes httpfs finish the parameters, which
		// is not safe to leave to concurrent first requests.
		params.http_util.InitializeClient(params, "https://localhost");
	}

	std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request &request,
	                                                     const Azure::Core::Context &context) override {
		context.ThrowIfCancelled();

		std::chrono::milliseconds connection_timeout {0};
		if (context.TryGetValue(Azure::Core::Http::_internal::HttpConnectionTimeout, connection_timeout) &&
		    connection_timeout.count() > 0) {
			// The managed identity credential uses this to find out quickly that there is no metadata endpoint
			auto params = HTTPUtil::Get(db).InitializeParameters(db, request.GetUrl().GetAbsoluteUrl());
			Configure(*params);
			params->timeout = static_cast<uint64_t>((connection_timeout.count() + 999) / 1000);
			return Send(request, context, *params,
			            [&](BaseRequest &http_request) { return params->http_util.Request(http_request); });
		}
		return Send(request, context, session.Parameters(),
		            [&](BaseRequest &http_request) { return session.Request(http_request); });
	}

private:
	void Configure(HTTPParams &params) const {
		// The SDK has its own retry policy and doesn't follow redirects
		params.retries = 0;
		params.follow_location = false;
		// HttpLoggingPolicy logs the requests, with Azure's redaction
		params.logger = nullptr;
		// A shared key signs the headers, so none can be added
		params.extra_headers.clear();
		// DuckDB checked the az:// or abfss:// path that the request is for
		params.skip_external_access_check = true;

		params.http_proxy.clear();
		params.http_proxy_port = 0;
		if (!proxy_options.proxy.empty()) {
			auto proxy = proxy_options.proxy;
			StringUtil::RTrim(proxy, "/");
			// 1080 is the port libcurl uses for a proxy without one
			HTTPUtil::ParseHTTPProxyHost(proxy, params.http_proxy, params.http_proxy_port, 1080);
		}
		params.http_proxy_username = proxy_options.username;
		params.http_proxy_password = proxy_options.password;
		// Last, as this also drops the connection reuse domain that was captured before the changes above
		params.RequireServerCertificateVerification();
	}

	template <class SEND>
	static std::unique_ptr<Azure::Core::Http::RawResponse>
	Send(Azure::Core::Http::Request &request, const Azure::Core::Context &context, HTTPParams &params, SEND &&send) {
		const auto &method = request.GetMethod();
		// GetAbsoluteUrl leaves out the '/' of an empty path, which HTTPUtil needs
		const auto &sdk_url = request.GetUrl();
		auto url = sdk_url.GetScheme() + "://" + sdk_url.GetHost();
		if (sdk_url.GetPort() != 0) {
			url += ":" + std::to_string(sdk_url.GetPort());
		}
		url += "/" + sdk_url.GetRelativeUrl();

		HTTPHeaders headers;
		for (auto &header : request.GetHeaders()) {
			// The HTTP client sets this from the body
			if (!StringUtil::CIEquals(header.first, "Content-Length")) {
				headers.Insert(header.first, header.second);
			}
		}
		std::vector<uint8_t> body;
		if (method == HttpMethod::Put || method == HttpMethod::Post || method == HttpMethod::Patch) {
			body = request.GetBodyStream()->ReadToEnd(context);
			// not null, which curl would take as no body at all rather than an empty one
			body.reserve(1);
		}

		std::vector<uint8_t> content;
		unique_ptr<HTTPResponse> response;
		const auto perform = [&](BaseRequest &http_request) {
			http_request.try_request = true;
			response = send(http_request);
		};
		if (method == HttpMethod::Get) {
			GetRequestInfo info(
			    url, headers, params,
			    [&](const HTTPResponse &started) {
				    content.clear();
				    idx_t length;
				    if (started.HasHeader("Content-Length") &&
				        TryCast::Operation<string_t, idx_t>(string_t(started.GetHeaderValue("Content-Length")), length,
				                                            false)) {
					    content.reserve(MinValue<idx_t>(length, MAX_RESERVED_CONTENT));
				    }
				    return true;
			    },
			    [&](const_data_ptr_t data, idx_t length) {
				    context.ThrowIfCancelled();
				    content.insert(content.end(), data, data + length);
				    return true;
			    });
			perform(info);
		} else if (method == HttpMethod::Head) {
			HeadRequestInfo info(url, headers, params);
			perform(info);
		} else if (method == HttpMethod::Delete) {
			DeleteRequestInfo info(url, headers, params);
			perform(info);
		} else if (method == HttpMethod::Put) {
			// No default content type for any of these: a shared key signs that there is none
			PutRequestInfo info(url, headers, params, body.data(), body.size(), "");
			perform(info);
		} else if (method == HttpMethod::Patch) {
			PatchRequestInfo info(url, headers, params, body.data(), body.size(), "");
			perform(info);
		} else if (method == HttpMethod::Post) {
			if (!headers.HasHeader("Content-Type")) {
				headers.Insert("Content-Type", "");
			}
			PostRequestInfo info(url, headers, params, body.data(), body.size());
			perform(info);
		} else {
			throw NotImplementedException("Azure HTTP method %s", method.ToString());
		}

		if (response->HasRequestError()) {
			// The type that the SDK's retry policy retries
			throw Azure::Core::Http::TransportException("Error while sending request. " + response->GetRequestError());
		}
		if (content.empty()) {
			// Responses that aren't streamed, such as errors
			content.assign(response->body.begin(), response->body.end());
		}
		auto result = std::make_unique<Azure::Core::Http::RawResponse>(
		    1, 1, static_cast<Azure::Core::Http::HttpStatusCode>(response->status), response->reason);
		for (auto &header : response->headers) {
			result->SetHeader(StringUtil::Lower(header.first), header.second);
		}
		result->SetBodyStream(std::make_unique<OwningBodyStream>(std::move(content)));
		return result;
	}

private:
	//! Limits what a server can make us allocate by only claiming to send a large body
	static constexpr idx_t MAX_RESERVED_CONTENT = 64ULL * 1024 * 1024;

	DatabaseInstance &db;
	const AzureProxyOptions proxy_options;
	HTTPTransportManager::Session session;
};

} // namespace

std::shared_ptr<Azure::Core::Http::HttpTransport> CreateHTTPUtilTransport(optional_ptr<FileOpener> opener,
                                                                          const AzureProxyOptions &proxy_options) {
	auto db = FileOpener::TryGetDatabase(opener);
	if (!db) {
		throw InternalException("Azure connections need a database, for its HTTPUtil");
	}
	// DuckDB's built-in HTTP client supports neither HTTPS nor PATCH
	if (!db->ExtensionIsLoaded("httpfs")) {
		ExtensionHelper::AutoLoadExtension(*db, "httpfs");
	}
	return std::make_shared<HTTPUtilTransport>(*db, opener, proxy_options);
}

} // namespace duckdb
