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

    Creates a new credential. The credential type is determined by which credential field is set. Set exactly one of &#x60;aws_iam_role&#x60;, &#x60;s3_compatible_access_key&#x60;, &#x60;gcp_service_account_key&#x60; and &#x60;gcp_server_identity&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;.  A &#x60;gcp_service_account_key&#x60; credential holds a Google Cloud service account key: the server encrypts its &#x60;private_key&#x60; with &#x60;server.credential-encryption-key&#x60; and never returns it, and its external locations must be &#x60;gs://&#x60; paths. A request for access under such a location is vended from the stored key. It fails with &#x60;FAILED_PRECONDITION&#x60; if Google rejects or refuses the key, &#x60;INVALID_ARGUMENT&#x60; if Google rejects the location, &#x60;UNAVAILABLE&#x60; if Google cannot be reached, and &#x60;INTERNAL&#x60; if Google rejects the server&#39;s clock.  A &#x60;gcp_server_identity&#x60; credential uses the Unity Catalog server&#39;s own Google Cloud Application Default Credentials (for example, a GKE Workload Identity or Compute Engine service account) without storing a key or requiring &#x60;server.credential-encryption-key&#x60;. All &#x60;gcp_server_identity&#x60; credentials share the server&#39;s single Google Cloud identity, so separate credential names do not isolate IAM boundaries. Creating one checks that Application Default Credentials are available on the server and fails with &#x60;FAILED_PRECONDITION&#x60; if not, or &#x60;UNAVAILABLE&#x60; if the cloud metadata service fails temporarily. Responses include &#x60;unity_catalog_service_account_email&#x60; when the server&#39;s credentials identify a service account; grant that account access to the GCS buckets covered by its external locations. Its external locations must be &#x60;gs://&#x60; paths. A request for access under such a location is vended by downscoping the server&#39;s Application Default Credentials. It fails with &#x60;FAILED_PRECONDITION&#x60; if Application Default Credentials are unavailable or Google rejects or refuses them, &#x60;INVALID_ARGUMENT&#x60; if Google rejects the location, &#x60;UNAVAILABLE&#x60; if Google cannot be reached, and &#x60;INTERNAL&#x60; if Google rejects the server&#39;s clock.  An &#x60;s3_compatible_access_key&#x60; credential holds an access key pair of S3-compatible storage. The server stores its secret access key encrypted with the server property &#x60;server.credential-encryption-key&#x60;; without that key, a create or update request that sets &#x60;s3_compatible_access_key&#x60; fails with &#x60;FAILED_PRECONDITION&#x60;. The credential holds no S3 endpoint: the S3 endpoint of the storage is the &#x60;endpoint&#x60; of each external location that uses the credential, so one credential can serve locations on several storage hosts, and vended credentials carry that location &#x60;endpoint&#x60;. The credential&#39;s optional &#x60;sts_endpoint&#x60; is where the server itself calls STS; it is never vended. &#x60;sts_endpoint&#x60; is &#x60;http[s]://host[:port]&#x60;, without a path (not even a trailing &#x60;/&#x60;), user info, a query or a fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. It is stored with the scheme and host in lowercase. With &#x60;role_arn&#x60;, the key pair signs AssumeRole on the storage&#39;s STS, and Unity Catalog vends short-lived credentials scoped to the requested path and privilege. Without it, the server property &#x60;server.s3-compatible-storage.static-key-vending&#x60; decides what clients receive:  * &#x60;endpoint-only&#x60; (default): the location&#39;s &#x60;external_location_settings&#x60;, but no keys;   engines bring their own. * &#x60;static-key&#x60;: the key pair itself. It is not scoped to the requested path or privilege,   and changing Unity Catalog permissions does not revoke a key pair already vended.  Vends with keys (&#x60;role_arn&#x60; sessions and &#x60;static-key&#x60; key pairs) suit only servers whose clients all read the vended &#x60;external_location_settings&#x60;: a client that does not would send the keys to AWS S3. Without &#x60;role_arn&#x60;, in both modes the vended &#x60;expiration_time&#x60; is a refetch time an hour ahead, not when the keys expire, and the Iceberg REST table config of a &#x60;static-key&#x60; vend carries no expiration. A running client need not fetch again then; the UC Hadoop connector picks up a changed endpoint on its first table load after &#x60;expiration_time&#x60;. The external locations of an &#x60;s3_compatible_access_key&#x60; credential must be &#x60;s3://&#x60; paths. Paths stay &#x60;s3://&lt;bucket&gt;/&lt;path&gt;&#x60; everywhere: a path reaches the storage at the &#x60;endpoint&#x60; of the external location covering it, so one bucket name can be on several storage systems under different, non-overlapping locations.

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

    Updates a credential. The caller must be a metastore admin, the credential owner, or have MANAGE on the credential. Set at most one of &#x60;aws_iam_role&#x60; and &#x60;s3_compatible_access_key&#x60;; setting both fails with &#x60;INVALID_ARGUMENT&#x60;. Either one replaces the stored credential as a whole, with no field-level merge: an &#x60;s3_compatible_access_key&#x60; update carries &#x60;secret_access_key&#x60; again, and leaving out &#x60;role_arn&#x60; removes it. Either one can change the credential&#39;s type only while no external location uses it; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Updates without either, such as of the name or comment, keep the stored credential.  A &#x60;gcp_service_account_key&#x60; or &#x60;gcp_server_identity&#x60; credential cannot change its type through this endpoint, and a &#x60;gcp_service_account_key&#x60; credential cannot change its private key. Their name, owner and comment can still be updated.  Whoever may update a credential is trusted with how the data under it is reached. Changing &#x60;sts_endpoint&#x60; of an &#x60;s3_compatible_access_key&#x60; credential moves where the credentials for every path under its external locations are issued, including for tables and volumes other principals own. The server itself connects to that endpoint.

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

