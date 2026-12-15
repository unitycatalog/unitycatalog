# EntityTagAssignmentsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createEntityTagAssignment**](EntityTagAssignmentsApi.md#createEntityTagAssignment) | **POST** /entity-tag-assignments | Create a tag assignment |
| [**deleteEntityTagAssignment**](EntityTagAssignmentsApi.md#deleteEntityTagAssignment) | **DELETE** /entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key} | Delete a tag assignment |
| [**getEntityTagAssignment**](EntityTagAssignmentsApi.md#getEntityTagAssignment) | **GET** /entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key} | Get a tag assignment |
| [**listEntityTagAssignments**](EntityTagAssignmentsApi.md#listEntityTagAssignments) | **GET** /entity-tag-assignments/{entity_type}/{entity_name}/tags | List tag assignments |
| [**updateEntityTagAssignment**](EntityTagAssignmentsApi.md#updateEntityTagAssignment) | **PATCH** /entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key} | Update a tag assignment |


<a name="createEntityTagAssignment"></a>
# **createEntityTagAssignment**
> EntityTagAssignment createEntityTagAssignment(EntityTagAssignment)

Create a tag assignment

    Assigns a tag to an entity. Fails with ALREADY_EXISTS when the entity already has an assignment with this key; change its value with updateEntityTagAssignment instead. Output-only fields in the request are ignored. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **EntityTagAssignment** | [**EntityTagAssignment**](../Models/EntityTagAssignment.md)|  | |

### Return type

[**EntityTagAssignment**](../Models/EntityTagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deleteEntityTagAssignment"></a>
# **deleteEntityTagAssignment**
> oas_any_type_not_mapped deleteEntityTagAssignment(entity\_type, entity\_name, tag\_key)

Delete a tag assignment

    Deletes the assignment of a tag key on an entity. Deleting a key the entity does not have fails with NOT_FOUND. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **entity\_type** | **String**| The type of the entity: catalogs, schemas, tables, columns or volumes.  | [default to null] |
| **entity\_name** | **String**| The fully qualified name of the entity. A column is named by its table&#39;s full name and the column name, for example main.default.customer_data.phone.  | [default to null] |
| **tag\_key** | **String**| The key of the tag. | [default to null] |

### Return type

[**oas_any_type_not_mapped**](../Models/AnyType.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getEntityTagAssignment"></a>
# **getEntityTagAssignment**
> EntityTagAssignment getEntityTagAssignment(entity\_type, entity\_name, tag\_key)

Get a tag assignment

    Gets the assignment of a tag key on an entity. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **entity\_type** | **String**| The type of the entity: catalogs, schemas, tables, columns or volumes.  | [default to null] |
| **entity\_name** | **String**| The fully qualified name of the entity. A column is named by its table&#39;s full name and the column name, for example main.default.customer_data.phone.  | [default to null] |
| **tag\_key** | **String**| The key of the tag. | [default to null] |

### Return type

[**EntityTagAssignment**](../Models/EntityTagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listEntityTagAssignments"></a>
# **listEntityTagAssignments**
> ListEntityTagAssignmentsResponse listEntityTagAssignments(entity\_type, entity\_name, max\_results, page\_token)

List tag assignments

    Lists the tag assignments made directly on an entity; the tags of its parents are not included. A page may be empty while next_page_token is present: read pages until next_page_token is absent. There is no guarantee of a specific ordering of the elements in the list. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **entity\_type** | **String**| The type of the entity: catalogs, schemas, tables, columns or volumes.  | [default to null] |
| **entity\_name** | **String**| The fully qualified name of the entity. A column is named by its table&#39;s full name and the column name, for example main.default.customer_data.phone.  | [default to null] |
| **max\_results** | **Integer**| Maximum number of tag assignments to return. - when set to a value greater than 0, the page length is the minimum of this value and a server configured value; - when set to 0, the page length is set to a server configured value; - when set to a value less than 0, an invalid parameter error is returned;  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to next page based on previous query.  | [optional] [default to null] |

### Return type

[**ListEntityTagAssignmentsResponse**](../Models/ListEntityTagAssignmentsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updateEntityTagAssignment"></a>
# **updateEntityTagAssignment**
> EntityTagAssignment updateEntityTagAssignment(entity\_type, entity\_name, tag\_key, update\_mask, EntityTagAssignment)

Update a tag assignment

    Updates the value of a tag assignment. The path identifies the assignment: entity_type, entity_name and tag_key in the body, when present, must equal the path values. Set tag_value to \&quot;\&quot; to make the tag key-only. Output-only fields in the body are ignored. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **entity\_type** | **String**| The type of the entity: catalogs, schemas, tables, columns or volumes.  | [default to null] |
| **entity\_name** | **String**| The fully qualified name of the entity. A column is named by its table&#39;s full name and the column name, for example main.default.customer_data.phone.  | [default to null] |
| **tag\_key** | **String**| The key of the tag. | [default to null] |
| **update\_mask** | **String**| Comma-separated names of the fields to update, without spaces. Only tag_value is updatable; * replaces all updatable fields.  | [default to null] |
| **EntityTagAssignment** | [**EntityTagAssignment**](../Models/EntityTagAssignment.md)|  | |

### Return type

[**EntityTagAssignment**](../Models/EntityTagAssignment.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

