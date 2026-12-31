# ExternalLocationsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createExternalLocation**](ExternalLocationsApi.md#createExternalLocation) | **POST** /external-locations | Create an external location |
| [**deleteExternalLocation**](ExternalLocationsApi.md#deleteExternalLocation) | **DELETE** /external-locations/{name} | Delete an external location |
| [**getExternalLocation**](ExternalLocationsApi.md#getExternalLocation) | **GET** /external-locations/{name} | Get an external location |
| [**listExternalLocations**](ExternalLocationsApi.md#listExternalLocations) | **GET** /external-locations | List external locations |
| [**updateExternalLocation**](ExternalLocationsApi.md#updateExternalLocation) | **PATCH** /external-locations/{name} | Update an external location |


<a name="createExternalLocation"></a>
# **createExternalLocation**
> ExternalLocationInfo createExternalLocation(CreateExternalLocation)

Create an external location

    Creates a new external location entry in the metastore. The caller must be a metastore admin to be able to create external locations. A location whose credential is &#x60;s3_compatible_access_key&#x60; must have an &#x60;s3://&#x60; URL and an &#x60;endpoint&#x60;; one whose credential is &#x60;gcp_service_account_key&#x60; must have a &#x60;gs://&#x60; URL; one whose credential is &#x60;azure_service_principal&#x60; must have an &#x60;abfss://&lt;container&gt;@&lt;account&gt;.dfs.core.windows.net/&lt;path&gt;&#x60; or &#x60;abfss://&lt;container&gt;@&lt;account&gt;.z&lt;nn&gt;.dfs.storage.azure.net/&lt;path&gt;&#x60; URL with a lowercase host and no port, query, or fragment. The Azure service principal path must contain neither percent escapes nor characters that require them (for example, both &#x60;/café&#x60; and &#x60;/caf%C3%A9&#x60; are rejected). A location with a credential other than &#x60;s3_compatible_access_key&#x60; must not have an &#x60;endpoint&#x60;. An Azure URL must not name the same path as, a parent of, or a child of another external location, including through an alias such as an &#x60;abfs&#x60;/&#x60;abfss&#x60; scheme change, a host case difference, or a percent-encoded path spelling. A request that breaks these rules fails with &#x60;INVALID_ARGUMENT&#x60;. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **CreateExternalLocation** | [**CreateExternalLocation**](../Models/CreateExternalLocation.md)|  | |

### Return type

[**ExternalLocationInfo**](../Models/ExternalLocationInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deleteExternalLocation"></a>
# **deleteExternalLocation**
> deleteExternalLocation(name, force)

Delete an external location

    Deletes the specified external location from the metastore. The caller must be a metastore admin, the external location owner, or have MANAGE on the external location. Unless force is true, the deletion fails while the location is in use: a table, volume or registered model is stored under it, a catalog or schema keeps its managed storage under it, or a storage cleanup is pending there.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the external location. | [default to null] |
| **force** | **Boolean**| Force deletion even if the external location is in use. | [optional] [default to null] |

### Return type

null (empty response body)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: Not defined

<a name="getExternalLocation"></a>
# **getExternalLocation**
> ExternalLocationInfo getExternalLocation(name, include\_browse)

Get an external location

    Gets an external location from the metastore. The caller must be a metastore admin, the owner of the external location, or a user with some privilege on the external location. A BROWSE grant alone requires include_browse&#x3D;true and returns discovery metadata with browse_only&#x3D;true. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the external location. | [default to null] |
| **include\_browse** | **Boolean**| Include discovery metadata for objects visible through BROWSE when ordinary access fails. Such objects have browse_only&#x3D;true. Ordinary access returns full metadata.  | [optional] [default to false] |

### Return type

[**ExternalLocationInfo**](../Models/ExternalLocationInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listExternalLocations"></a>
# **listExternalLocations**
> ListExternalLocationsResponse listExternalLocations(max\_results, page\_token, include\_browse)

List external locations

    Gets an array of external locations (ExternalLocationInfo objects) from the metastore. The caller must be a metastore admin, the owner of the external location, or a user with some privilege on the external location. Locations visible only through BROWSE are included only with include_browse&#x3D;true and return discovery metadata with browse_only&#x3D;true. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **max\_results** | **Integer**| Maximum number of external locations to return. If not set, all external locations are returned.  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to the next page. | [optional] [default to null] |
| **include\_browse** | **Boolean**| Include discovery metadata for objects visible through BROWSE when ordinary access fails. Such objects have browse_only&#x3D;true. Ordinary access returns full metadata.  | [optional] [default to false] |

### Return type

[**ListExternalLocationsResponse**](../Models/ListExternalLocationsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updateExternalLocation"></a>
# **updateExternalLocation**
> ExternalLocationInfo updateExternalLocation(name, UpdateExternalLocation)

Update an external location

    Updates an external location in the metastore. The caller must be a metastore admin, the external location owner, or have MANAGE on the external location. Unless force is true, changing the url fails if the location is in use (as described for deleting it), unless the new url is the same as, or a parent of, the old one. Changing &#x60;endpoint&#x60; or &#x60;path_style_access&#x60; fails the same way while the location is in use, unless force is true; an &#x60;endpoint&#x60; that differs from the stored one only in the case of its scheme or host is no change. Such a refusal fails with &#x60;INVALID_ARGUMENT&#x60;, or with &#x60;FAILED_PRECONDITION&#x60; when a storage cleanup is pending at, above or under the url. A location whose credential is &#x60;s3_compatible_access_key&#x60; must have an &#x60;s3://&#x60; URL and an &#x60;endpoint&#x60;; one whose credential is &#x60;gcp_service_account_key&#x60; must have a &#x60;gs://&#x60; URL; one whose credential is &#x60;azure_service_principal&#x60; must have an &#x60;abfss://&lt;container&gt;@&lt;account&gt;.dfs.core.windows.net/&lt;path&gt;&#x60; or &#x60;abfss://&lt;container&gt;@&lt;account&gt;.z&lt;nn&gt;.dfs.storage.azure.net/&lt;path&gt;&#x60; URL with a lowercase host and no port, query, or fragment. The Azure service principal path must contain neither percent escapes nor characters that require them (for example, both &#x60;/café&#x60; and &#x60;/caf%C3%A9&#x60; are rejected). A location with a credential other than &#x60;s3_compatible_access_key&#x60; must not have an &#x60;endpoint&#x60;. An update without &#x60;endpoint&#x60; keeps the stored one. A location keeps its storage kind, even after its credential was force-deleted: one with an &#x60;endpoint&#x60; can only get an &#x60;s3_compatible_access_key&#x60; credential, and one without can get neither an &#x60;endpoint&#x60; nor such a credential. To move a location to other storage, delete it and create a new one. An update that breaks any of these storage rules fails with &#x60;INVALID_ARGUMENT&#x60;. A new Azure URL must not name the same path as, a parent of, or a child of another external location, including through an alias such as an &#x60;abfs&#x60;/&#x60;abfss&#x60; scheme change, a host case difference, or a percent-encoded path spelling. Such an overlap fails with &#x60;INVALID_ARGUMENT&#x60;. Whoever may update a location is trusted with where the data under it lives: changing &#x60;endpoint&#x60; moves data access for every path under the location, including tables and volumes other principals own, to the new host, which the server itself connects to.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **name** | **String**| Name of the external location. | [default to null] |
| **UpdateExternalLocation** | [**UpdateExternalLocation**](../Models/UpdateExternalLocation.md)|  | |

### Return type

[**ExternalLocationInfo**](../Models/ExternalLocationInfo.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

