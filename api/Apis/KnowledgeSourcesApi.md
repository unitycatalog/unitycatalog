# KnowledgeSourcesApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createKnowledgeSource**](KnowledgeSourcesApi.md#createKnowledgeSource) | **POST** /knowledge/sources | Create a knowledge source |
| [**deleteKnowledgeSource**](KnowledgeSourcesApi.md#deleteKnowledgeSource) | **DELETE** /knowledge/sources/{source_id} | Delete a knowledge source |
| [**finishSyncRun**](KnowledgeSourcesApi.md#finishSyncRun) | **POST** /knowledge/sources/{source_id}/runs/{run_id}/finish | Finish a sync run |
| [**getKnowledgeSource**](KnowledgeSourcesApi.md#getKnowledgeSource) | **GET** /knowledge/sources/{source_id} | Get a knowledge source |
| [**listKnowledgeSources**](KnowledgeSourcesApi.md#listKnowledgeSources) | **GET** /knowledge/sources | List knowledge sources |
| [**mergeKnowledgeSourceItems**](KnowledgeSourcesApi.md#mergeKnowledgeSourceItems) | **POST** /knowledge/sources/{source_id}/merge | Merge knowledge items into a running sync run |
| [**startSyncRun**](KnowledgeSourcesApi.md#startSyncRun) | **POST** /knowledge/sources/{source_id}/runs | Start a sync run |
| [**updateKnowledgeSource**](KnowledgeSourcesApi.md#updateKnowledgeSource) | **PATCH** /knowledge/sources/{source_id} | Update a knowledge source |


<a name="createKnowledgeSource"></a>
# **createKnowledgeSource**
> KnowledgeSource createKnowledgeSource(KnowledgeSource, request\_id)

Create a knowledge source

    Creates a knowledge source, the target of one connector that syncs snippets into the catalog. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **KnowledgeSource** | [**KnowledgeSource**](../Models/KnowledgeSource.md)|  | |
| **request\_id** | **String**| Idempotency key for the request. A UUID. Repeating the request with the same request_id returns the original knowledge source instead of creating a new one.  | [optional] [default to null] |

### Return type

[**KnowledgeSource**](../Models/KnowledgeSource.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deleteKnowledgeSource"></a>
# **deleteKnowledgeSource**
> Object deleteKnowledgeSource(source\_id)

Delete a knowledge source

    Deletes the knowledge source that matches the supplied ID, together with the snippets the source&#39;s runs produced. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="finishSyncRun"></a>
# **finishSyncRun**
> SyncRun finishSyncRun(source\_id, run\_id, force)

Finish a sync run

    Finishes the sync run, replacing the source&#39;s earlier output with what the run sent: snippets the run didn&#39;t send are no longer served. If the fail-safe refuses a drop, finish returns 400 FAILED_PRECONDITION and the run ends FAILED_SAFE. A subsequent source GET shows that state and its merge counts in latest_run. force&#x3D;true skips the fail-safe check. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |
| **run\_id** | **String**| The ID of the sync run to finish, a string holding an integer. | [default to null] |
| **force** | **Boolean**| Skip the fail-safe check on dropped records. | [optional] [default to null] |

### Return type

[**SyncRun**](../Models/SyncRun.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getKnowledgeSource"></a>
# **getKnowledgeSource**
> KnowledgeSource getKnowledgeSource(source\_id)

Get a knowledge source

    Gets the specified knowledge source, including its most recent sync run. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |

### Return type

[**KnowledgeSource**](../Models/KnowledgeSource.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listKnowledgeSources"></a>
# **listKnowledgeSources**
> ListKnowledgeSourcesResponse listKnowledgeSources(page\_size, page\_token)

List knowledge sources

    Lists the knowledge sources. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_size** | **Integer**| Maximum number of sources to return, from 1 to 100. 0 or absent gives the default of 50. A larger value is rejected with an invalid parameter error.  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to next page based on previous query.  | [optional] [default to null] |

### Return type

[**ListKnowledgeSourcesResponse**](../Models/ListKnowledgeSourcesResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="mergeKnowledgeSourceItems"></a>
# **mergeKnowledgeSourceItems**
> MergeKnowledgeSourceItemsResponse mergeKnowledgeSourceItems(source\_id, MergeKnowledgeSourceItemsRequest)

Merge knowledge items into a running sync run

    Adds snippets to the source&#39;s running sync run, matched on the producer&#39;s external_id. Needs a metastore admin; with authorization off, it is allowed. The response holds one result per item, in request order; each item succeeds or fails on its own, while checks on the request as a whole (its size, or a duplicate external_id) fail the whole request. An item that links a UC table that doesn&#39;t exist fails alone, with NOT_FOUND. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |
| **MergeKnowledgeSourceItemsRequest** | [**MergeKnowledgeSourceItemsRequest**](../Models/MergeKnowledgeSourceItemsRequest.md)|  | |

### Return type

[**MergeKnowledgeSourceItemsResponse**](../Models/MergeKnowledgeSourceItemsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="startSyncRun"></a>
# **startSyncRun**
> SyncRun startSyncRun(source\_id)

Start a sync run

    Starts a sync run for the knowledge source and supersedes its running run, if there is one. Starting a run is safe to retry, because a newer run simply supersedes the older one. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |

### Return type

[**SyncRun**](../Models/SyncRun.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updateKnowledgeSource"></a>
# **updateKnowledgeSource**
> KnowledgeSource updateKnowledgeSource(source\_id, KnowledgeSource, update\_mask)

Update a knowledge source

    Updates the knowledge source that matches the supplied ID. The fields to change are selected by the update_mask query parameter, which accepts display_name and description. Needs a metastore admin; with authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **source\_id** | **String**| The ID of the knowledge source. | [default to null] |
| **KnowledgeSource** | [**KnowledgeSource**](../Models/KnowledgeSource.md)|  | |
| **update\_mask** | **String**| The fields to update, as a comma-separated list of field names. Fields left out of the mask keep their stored values.  | [optional] [default to null] |

### Return type

[**KnowledgeSource**](../Models/KnowledgeSource.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

