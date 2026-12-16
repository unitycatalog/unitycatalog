# SnippetsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**getSnippet**](SnippetsApi.md#getSnippet) | **GET** /knowledge/snippets/{snippet_id} | Get a snippet |
| [**listSnippets**](SnippetsApi.md#listSnippets) | **GET** /knowledge/snippets | List snippets |


<a name="getSnippet"></a>
# **getSnippet**
> Snippet getSnippet(snippet\_id)

Get a snippet

    Gets the specified snippet. Needs a metastore admin; anyone else gets PERMISSION_DENIED (403). With authorization off, it is allowed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **snippet\_id** | **String**| The ID of the snippet. | [default to null] |

### Return type

[**Snippet**](../Models/Snippet.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listSnippets"></a>
# **listSnippets**
> ListSnippetsResponse listSnippets(page\_size, page\_token, filter)

List snippets

    Lists snippets newest first, paged by creation time and name. Needs a metastore admin; anyone else gets PERMISSION_DENIED (403). With authorization off, it is allowed. The filter takes source, domain and table, joined with AND, such as filter&#x3D;source &#x3D; \&quot;sources/finance-wiki\&quot; AND table &#x3D; \&quot;main.sales.orders\&quot;. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_size** | **Integer**| Maximum number of snippets to return, from 1 to 100. 0 or absent gives the default of 50. A larger value is rejected with an invalid parameter error.  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to go to next page based on previous query.  | [optional] [default to null] |
| **filter** | **String**| A filter over the snippets, by source, domain or table, such as filter&#x3D;domain &#x3D; \&quot;domains/finance\&quot;.  | [optional] [default to null] |

### Return type

[**ListSnippetsResponse**](../Models/ListSnippetsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

