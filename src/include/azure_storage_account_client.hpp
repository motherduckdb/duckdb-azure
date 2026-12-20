#pragma once

#include <functional>
#include <memory>
#include <string>

#include <azure/core/http/policies/policy.hpp>
#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>

#include "duckdb/common/file_opener.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include "azure_parsed_url.hpp"

struct sockaddr;

namespace duckdb {
class DatabaseInstance;

class ClientContext;

//! `catalog` is the catalog on whose behalf the storage account is accessed (see BaseSecret::catalog), or empty
Azure::Storage::Blobs::BlobServiceClient ConnectToBlobStorageAccount(optional_ptr<FileOpener> opener,
                                                                     const std::string &path,
                                                                     const AzureParsedUrl &azure_parsed_url,
                                                                     const Identifier &catalog = Identifier());

Azure::Storage::Files::DataLake::DataLakeServiceClient
ConnectToDfsStorageAccount(optional_ptr<FileOpener> opener, const std::string &path,
                           const AzureParsedUrl &azure_parsed_url, const Identifier &catalog = Identifier());

// Scopes match by prefix, and the path is used as given: a directory operation passes its path with a trailing '/',
// so that a secret scoped to '<dir>/' covers the directory itself, while a file operation on '<dir>' looks up '<dir>'.
const SecretMatch LookupSecret(optional_ptr<FileOpener> opener, const std::string &path, const Identifier &catalog);

struct AzureAccessToken {
	std::string token;
	int64_t expiration_epoch_ms = 0;
};

//! Mint a bearer token for `token_scope` from the credential chain configured in a credential_chain secret
AzureAccessToken FetchAzureAccessToken(ClientContext &context, const KeyValueSecret &secret,
                                       const std::string &token_scope);

//! Adds a policy to the pipeline of every storage client created afterwards, around all retries of an operation
void AddStorageClientPolicy(std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> policy);

//! Returns why a connection to the address is refused, or an empty string if it's allowed
using SocketFilter = std::shared_ptr<const std::function<std::string(const sockaddr &)>>;

//! Checks the resolved address of every connection opened by the storage and credential clients that are created for
//! the database afterwards. Unlike a policy, it also covers the token requests of credentials and the hosts a name
//! resolves to.
void SetSocketFilter(DatabaseInstance &db, SocketFilter filter);

//! Refuses the credential_chain and managed_identity providers for the database. They find credentials
//! that are not in the secret (the process' Azure CLI login, environment variables, workload identity or managed
//! identity), which a host that runs queries for others must not lend to them.
void DisableImplicitAzureCredentials(DatabaseInstance &db);
} // namespace duckdb
