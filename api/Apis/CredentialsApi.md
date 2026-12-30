# CredentialsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createCredential**](CredentialsApi.md#createCredential) | **POST** /credentials | Create a credential |
| [**deleteCredential**](CredentialsApi.md#deleteCredential) | **DELETE** /credentials/{name} | Delete a credential |
| [**getCredential**](CredentialsApi.md#getCredential) | **GET** /credentials/{name} | Get a credential |
| [**listCredentials**](CredentialsApi.md#listCredentials) | **GET** /credentials | List credentials |
| [**updateCredential**](CredentialsApi.md#updateCredential) | **PATCH** /credentials/{name} | Update a credential |


<a name="createCredential"></a>
# **createCredential**
> CredentialInfo createCredential(CreateCredentialRequest)

Create a credential

    Creates a new credential. The credential type is determined by which credential field is set. Set exactly one of &#x60;aws_iam_role&#x60;, &#x60;s3_compatible_access_key&#x60;, &#x60;gcp_service_account_key&#x60;, &#x60;gcp_service_account&#x60; and &#x60;azure_service_principal&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;.  An &#x60;azure_service_principal&#x60; credential holds a Microsoft Entra ID service principal. Its &#x60;client_secret&#x60; is write-only and never returned.  A &#x60;gcp_service_account_key&#x60; credential holds a Google Cloud service account key: the server encrypts its &#x60;private_key&#x60; with &#x60;server.credential-encryption-key&#x60; and never returns it, and its external locations must be &#x60;gs://&#x60; paths. A request for access under such a location is vended from the stored key. It fails with &#x60;FAILED_PRECONDITION&#x60; if Google rejects or refuses the key, &#x60;INVALID_ARGUMENT&#x60; if Google rejects the location, &#x60;UNAVAILABLE&#x60; if Google cannot be reached, and &#x60;INTERNAL&#x60; if Google rejects the server&#39;s clock.  A &#x60;gcp_service_account&#x60; credential identifies a Google Cloud service account that the server impersonates using its own Google Cloud Application Default Credentials (for example, GKE Workload Identity or a Compute Engine service account). No private key is stored and &#x60;server.credential-encryption-key&#x60; is not required. Creating one checks that the server has usable Application Default Credentials (failing with &#x60;FAILED_PRECONDITION&#x60; if not, or &#x60;UNAVAILABLE&#x60; if Google&#39;s metadata server cannot be reached) and enforces that &#x60;service_account_email&#x60; is unique among &#x60;gcp_service_account&#x60; credentials in the metastore (failing with &#x60;ALREADY_EXISTS&#x60; if already in use). It does not call IAM impersonation at creation time so administrators can first create the credential to obtain &#x60;unity_catalog_service_account_email&#x60; (when the server&#39;s credentials identify a service account) and then grant &#x60;roles/iam.serviceAccountTokenCreator&#x60; on &#x60;service_account_email&#x60;, and grant &#x60;service_account_email&#x60; &#x60;roles/storage.objectViewer&#x60; (read) or &#x60;roles/storage.objectAdmin&#x60; (read/write) on the target GCS buckets. Unity Catalog does not verify creator-level entitlement to &#x60;service_account_email&#x60;: treat &#x60;CREATE_STORAGE_CREDENTIAL&#x60; and &#x60;MANAGE&#x60; on &#x60;gcp_service_account&#x60; credentials as administrative privileges, and on GCP grant &#x60;roles/iam.serviceAccountTokenCreator&#x60; to the server&#39;s service account only on target service accounts intended for Unity Catalog storage access. Its external locations must be &#x60;gs://&#x60; paths. A request for access under such a location impersonates &#x60;service_account_email&#x60; and downscopes the token to the requested path, failing with &#x60;FAILED_PRECONDITION&#x60; if the server lacks credentials or Google refuses impersonation, &#x60;INVALID_ARGUMENT&#x60; if Google rejects the location, &#x60;UNAVAILABLE&#x60; if Google cannot be reached, and &#x60;INTERNAL&#x60; if Google rejects the server&#39;s clock.  An &#x60;s3_compatible_access_key&#x60; credential holds an access key pair of S3-compatible storage. The server stores its secret access key encrypted with the server property &#x60;server.credential-encryption-key&#x60;; without that key, a create or update request that sets &#x60;s3_compatible_access_key&#x60; fails with &#x60;FAILED_PRECONDITION&#x60;. The credential holds no S3 endpoint: the S3 endpoint of the storage is the &#x60;endpoint&#x60; of each external location that uses the credential, so one credential can serve locations on several storage hosts, and vended credentials carry that location &#x60;endpoint&#x60;. The credential&#39;s optional &#x60;sts_endpoint&#x60; is where the server itself calls STS; it is never vended. &#x60;sts_endpoint&#x60; is &#x60;http[s]://host[:port]&#x60;, without a path (not even a trailing &#x60;/&#x60;), user info, a query or a fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. It is stored with the scheme and host in lowercase. With &#x60;role_arn&#x60;, the key pair signs AssumeRole on the storage&#39;s STS, and Unity Catalog vends short-lived credentials scoped to the requested path and privilege. Without it, the server property &#x60;server.s3-compatible-storage.static-key-vending&#x60; decides what clients receive:  * &#x60;endpoint-only&#x60; (default): the location&#39;s &#x60;external_location_settings&#x60;, but no keys;   engines bring their own. * &#x60;static-key&#x60;: the key pair itself. It is not scoped to the requested path or privilege,   and changing Unity Catalog permissions does not revoke a key pair already vended.  Vends with keys (&#x60;role_arn&#x60; sessions and &#x60;static-key&#x60; key pairs) suit only servers whose clients all read the vended &#x60;external_location_settings&#x60;: a client that does not would send the keys to AWS S3. Without &#x60;role_arn&#x60;, in both modes the vended &#x60;expiration_time&#x60; is a refetch time an hour ahead, not when the keys expire, and the Iceberg REST table config of a &#x60;static-key&#x60; vend carries no expiration. A running client need not fetch again then; the UC Hadoop connector picks up a changed endpoint on its first table load after &#x60;expiration_time&#x60;. The external locations of an &#x60;s3_compatible_access_key&#x60; credential must be &#x60;s3://&#x60; paths. Paths stay &#x60;s3://&lt;bucket&gt;/&lt;path&gt;&#x60; everywhere: a path reaches the storage at the &#x60;endpoint&#x60; of the external location covering it, so one bucket name can be on several storage systems under different, non-overlapping locations.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **CreateCredentialRequest** | [**CreateCredentialRequest**](../Models/CreateCredentialRequest.md)|  | [optional] |

### Return type

[**CredentialInfo**](../Models/CredentialInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deleteCredential"></a>
# **deleteCredential**
> oas_any_type_not_mapped deleteCredential(name, force)

Delete a credential

    Deletes a credential from the metastore. The caller must be a metastore admin, the credential owner, or have MANAGE on the credential.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the credential. | [default to null] |
| **force** | **Boolean**| Force deletion even if there are dependent external locations. The dependent external locations are kept, and they have no credential until they are updated with a new credential_name. | [optional] [default to null] |

### Return type

[**oas_any_type_not_mapped**](../Models/AnyType.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getCredential"></a>
# **getCredential**
> CredentialInfo getCredential(name)

Get a credential

    Gets a credential from the metastore. The caller must be a metastore admin, the owner of the credential, or have some permission on the credential. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the credential. | [default to null] |

### Return type

[**CredentialInfo**](../Models/CredentialInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listCredentials"></a>
# **listCredentials**
> ListCredentialsResponse listCredentials(max\_results, page\_token, purpose)

List credentials

    Gets an array of credentials (as __CredentialInfo__ objects). The array is limited to only those credentials the caller has permission to access. If the caller is a metastore admin, retrieval of credentials is unrestricted. There is no guarantee of a specific ordering of the elements in the array. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **max\_results** | **Integer**| Maximum number of credentials to return.   - If not set, the default max page size is used.   - When set to a value greater than 0, the page length is the minimum of     this value and a server-configured value.   - When set to 0, the page length is set to a server-configured value     (recommended).   - When set to a value less than 0, an invalid parameter error is     returned.  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to next page based on previous query. | [optional] [default to null] |
| **purpose** | [**CredentialPurpose**](../Models/.md)| Return only credentials for the specified purpose. | [optional] [default to null] [enum: STORAGE] |

### Return type

[**ListCredentialsResponse**](../Models/ListCredentialsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updateCredential"></a>
# **updateCredential**
> CredentialInfo updateCredential(name, UpdateCredentialRequest)

Update a credential

    Updates a credential. The caller must be a metastore admin, the credential owner, or have MANAGE on the credential. Set at most one of &#x60;aws_iam_role&#x60;, &#x60;s3_compatible_access_key&#x60;, &#x60;gcp_service_account_key&#x60; and &#x60;gcp_service_account&#x60;. Setting more than one fails with &#x60;INVALID_ARGUMENT&#x60;. The supplied value replaces the credential-specific fields in full, preserving the ID, owner, grants and external locations. For &#x60;s3_compatible_access_key&#x60;, supply &#x60;secret_access_key&#x60; again; omitting &#x60;role_arn&#x60; removes it. For &#x60;gcp_service_account_key&#x60;, supply &#x60;email&#x60;, &#x60;private_key_id&#x60; and &#x60;private_key&#x60; together. For &#x60;gcp_service_account&#x60;, setting &#x60;gcp_service_account&#x60; updates its &#x60;service_account_email&#x60; (even while external locations use it). &#x60;service_account_email&#x60; must be a valid service account email, is stored and returned in lowercase, and is compared case-insensitively for uniqueness, failing with &#x60;ALREADY_EXISTS&#x60; if another &#x60;gcp_service_account&#x60; credential already uses that email. Setting none of the four keeps the stored credential.  A credential cannot change to or from &#x60;gcp_service_account_key&#x60; or &#x60;gcp_service_account&#x60;. An &#x60;azure_service_principal&#x60; credential cannot change its type or client secret through this endpoint (its name, comment, and owner can still be updated). Other type changes are allowed only while no external location uses the credential. A disallowed type change fails with &#x60;INVALID_ARGUMENT&#x60;.  Whoever may update a credential is trusted with how the data under it is reached. Changing &#x60;sts_endpoint&#x60; of an &#x60;s3_compatible_access_key&#x60; credential moves where the credentials for every path under its external locations are issued, including for tables and volumes other principals own. The server itself connects to that endpoint. Replacing the GCP key or updating &#x60;service_account_email&#x60; changes the identity used for every path under the credential&#39;s external locations.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the credential. | [default to null] |
| **UpdateCredentialRequest** | [**UpdateCredentialRequest**](../Models/UpdateCredentialRequest.md)|  | [optional] |

### Return type

[**CredentialInfo**](../Models/CredentialInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

