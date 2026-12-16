# TagsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**deleteCatalogTag**](TagsApi.md#deleteCatalogTag) | **DELETE** /catalogs/{full_name}/tags/{tag_key} | Remove a tag from a catalog |
| [**deleteFunctionTag**](TagsApi.md#deleteFunctionTag) | **DELETE** /functions/{full_name}/tags/{tag_key} | Remove a tag from a function |
| [**deleteSchemaTag**](TagsApi.md#deleteSchemaTag) | **DELETE** /schemas/{full_name}/tags/{tag_key} | Remove a tag from a schema |
| [**deleteTableTag**](TagsApi.md#deleteTableTag) | **DELETE** /tables/{full_name}/tags/{tag_key} | Remove a tag from a table |
| [**getCatalogTags**](TagsApi.md#getCatalogTags) | **GET** /catalogs/{full_name}/tags | List the tags of a catalog |
| [**getFunctionTags**](TagsApi.md#getFunctionTags) | **GET** /functions/{full_name}/tags | List the tags of a function |
| [**getSchemaTags**](TagsApi.md#getSchemaTags) | **GET** /schemas/{full_name}/tags | List the tags of a schema |
| [**getTableTags**](TagsApi.md#getTableTags) | **GET** /tables/{full_name}/tags | List the tags of a table |
| [**listTags**](TagsApi.md#listTags) | **GET** /tags | Find tag assignments |
| [**setCatalogTag**](TagsApi.md#setCatalogTag) | **PUT** /catalogs/{full_name}/tags/{tag_key} | Assign a tag to a catalog |
| [**setFunctionTag**](TagsApi.md#setFunctionTag) | **PUT** /functions/{full_name}/tags/{tag_key} | Assign a tag to a function |
| [**setSchemaTag**](TagsApi.md#setSchemaTag) | **PUT** /schemas/{full_name}/tags/{tag_key} | Assign a tag to a schema |
| [**setTableTag**](TagsApi.md#setTableTag) | **PUT** /tables/{full_name}/tags/{tag_key} | Assign a tag to a table |


<a name="deleteCatalogTag"></a>
# **deleteCatalogTag**
> Object deleteCatalogTag(full\_name, tag\_key)

Remove a tag from a catalog

    Removes the tag assignment. Idempotent: removing an absent key succeeds and does nothing. Removing a tag needs APPLY TAG on the catalog, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The name of the catalog. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="deleteFunctionTag"></a>
# **deleteFunctionTag**
> Object deleteFunctionTag(full\_name, tag\_key)

Remove a tag from a function

    Removes the tag assignment. Idempotent: removing an absent key succeeds and does nothing. Removing a tag needs APPLY TAG on the function, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the function. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="deleteSchemaTag"></a>
# **deleteSchemaTag**
> Object deleteSchemaTag(full\_name, tag\_key)

Remove a tag from a schema

    Removes the tag assignment. Idempotent: removing an absent key succeeds and does nothing. Removing a tag needs APPLY TAG on the schema, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the schema. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="deleteTableTag"></a>
# **deleteTableTag**
> Object deleteTableTag(full\_name, tag\_key)

Remove a tag from a table

    Removes the tag assignment. Idempotent: removing an absent key succeeds and does nothing. Removing a tag needs APPLY TAG on the table, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the table. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getCatalogTags"></a>
# **getCatalogTags**
> ListTagsResponse getCatalogTags(full\_name)

List the tags of a catalog

    Lists the tags assigned to the catalog. Direct tags only; tags are not inherited. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The name of the catalog. | [default to null] |

### Return type

[**ListTagsResponse**](../Models/ListTagsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getFunctionTags"></a>
# **getFunctionTags**
> ListTagsResponse getFunctionTags(full\_name)

List the tags of a function

    Lists the tags assigned to the function. Direct tags only; tags are not inherited. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the function. | [default to null] |

### Return type

[**ListTagsResponse**](../Models/ListTagsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getSchemaTags"></a>
# **getSchemaTags**
> ListTagsResponse getSchemaTags(full\_name)

List the tags of a schema

    Lists the tags assigned to the schema. Direct tags only; tags are not inherited. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the schema. | [default to null] |

### Return type

[**ListTagsResponse**](../Models/ListTagsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getTableTags"></a>
# **getTableTags**
> ListTagsResponse getTableTags(full\_name)

List the tags of a table

    Lists the tags assigned to the table. Direct tags only; tags are not inherited. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the table. | [default to null] |

### Return type

[**ListTagsResponse**](../Models/ListTagsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listTags"></a>
# **listTags**
> ListTagAssignmentsResponse listTags(tag\_key, tag\_value, securable\_type, catalog\_name, schema\_name, max\_results, page\_token)

Find tag assignments

    Finds tag assignments. The request needs a tag_key, or a catalog_name or schema_name scope. Only direct assignments are returned; tags are not inherited. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **tag\_key** | **String**| The tag key to find. Optional. | [optional] [default to null] |
| **tag\_value** | **String**| The tag value to find. Optional. | [optional] [default to null] |
| **securable\_type** | [**SecurableType**](../Models/.md)| Restricts the result to one securable type. Optional. | [optional] [default to null] [enum: metastore, catalog, schema, table, function, volume, registered_model, external_location, credential, domain] |
| **catalog\_name** | **String**| Restricts the result to the catalog and the objects inside it. Optional. | [optional] [default to null] |
| **schema\_name** | **String**| The full name of the schema to restrict the result to, with the objects inside it. Optional. | [optional] [default to null] |
| **max\_results** | **Integer**| Maximum number of assignments to return. - when set to a value greater than 0, the page length is the minimum of this value and a server configured value; - when set to 0, the page length is set to a server configured value; - when set to a value less than 0, an invalid parameter error is returned;  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to next page based on previous query.  | [optional] [default to null] |

### Return type

[**ListTagAssignmentsResponse**](../Models/ListTagAssignmentsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="setCatalogTag"></a>
# **setCatalogTag**
> TagAssignment setCatalogTag(full\_name, tag\_key, CreateTag)

Assign a tag to a catalog

    Assigns a tag to the catalog, or replaces the value of the key&#39;s existing assignment. Idempotent. Writing a tag needs APPLY TAG on the catalog, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The name of the catalog. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |
| **CreateTag** | [**CreateTag**](../Models/CreateTag.md)|  | |

### Return type

[**TagAssignment**](../Models/TagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="setFunctionTag"></a>
# **setFunctionTag**
> TagAssignment setFunctionTag(full\_name, tag\_key, CreateTag)

Assign a tag to a function

    Assigns a tag to the function, or replaces the value of the key&#39;s existing assignment. Idempotent. Writing a tag needs APPLY TAG on the function, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the function. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |
| **CreateTag** | [**CreateTag**](../Models/CreateTag.md)|  | |

### Return type

[**TagAssignment**](../Models/TagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="setSchemaTag"></a>
# **setSchemaTag**
> TagAssignment setSchemaTag(full\_name, tag\_key, CreateTag)

Assign a tag to a schema

    Assigns a tag to the schema, or replaces the value of the key&#39;s existing assignment. Idempotent. Writing a tag needs APPLY TAG on the schema, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the schema. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |
| **CreateTag** | [**CreateTag**](../Models/CreateTag.md)|  | |

### Return type

[**TagAssignment**](../Models/TagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="setTableTag"></a>
# **setTableTag**
> TagAssignment setTableTag(full\_name, tag\_key, CreateTag)

Assign a tag to a table

    Assigns a tag to the table, or replaces the value of the key&#39;s existing assignment. Idempotent. Writing a tag needs APPLY TAG on the table, or ownership of it. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **full\_name** | **String**| The full name of the table. | [default to null] |
| **tag\_key** | **String**| The tag key: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace. Keys under system. and uc. are reserved.  | [default to null] |
| **CreateTag** | [**CreateTag**](../Models/CreateTag.md)|  | |

### Return type

[**TagAssignment**](../Models/TagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

