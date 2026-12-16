# PagesApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createPage**](PagesApi.md#createPage) | **POST** /knowledge/pages | Create a knowledge page |
| [**createPageAssetLink**](PagesApi.md#createPageAssetLink) | **POST** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links | Create a page asset link |
| [**deletePage**](PagesApi.md#deletePage) | **DELETE** /knowledge/pages/{page_id} | Delete a knowledge page |
| [**deletePageAssetLink**](PagesApi.md#deletePageAssetLink) | **DELETE** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id} | Delete a page asset link |
| [**getPage**](PagesApi.md#getPage) | **GET** /knowledge/pages/{page_id} | Get a knowledge page |
| [**getPageAssetLink**](PagesApi.md#getPageAssetLink) | **GET** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id} | Get a page asset link |
| [**listPageAssetLinks**](PagesApi.md#listPageAssetLinks) | **GET** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links | List a page&#39;s asset links in a category |
| [**listPages**](PagesApi.md#listPages) | **GET** /knowledge/pages | List knowledge pages |
| [**updatePage**](PagesApi.md#updatePage) | **PATCH** /knowledge/pages/{page_id} | Update a knowledge page |


<a name="createPage"></a>
# **createPage**
> Page createPage(Page, request\_id)

Create a knowledge page

    Creates a knowledge page. Any authenticated principal who can read the domain may create a DRAFT page that they own. Creating a PUBLISHED page, or one owned by someone else, needs MODIFY (page manager) or MANAGE (domain admin) on the domain. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **Page** | [**Page**](../Models/Page.md)|  | |
| **request\_id** | **String**| A UUIDv4 identifying a retryable create request. Repeating the request with the same request_id returns the original page instead of creating a new one. | [optional] [default to null] |

### Return type

[**Page**](../Models/Page.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="createPageAssetLink"></a>
# **createPageAssetLink**
> PageAssetLink createPageAssetLink(page\_id, category, PageAssetLink)

Create a page asset link

    Creates a link, following the page&#39;s edit rule: an owner may add links to their own draft; otherwise MODIFY (page manager) or MANAGE (domain admin) on the domain is needed. Links are immutable, and creating a duplicate returns the existing link. Each page may have at most 200 links in each category. An additional non-duplicate link returns 400 FAILED_PRECONDITION. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |
| **category** | [**AssetLinkCategory**](../Models/.md)|  | [default to null] [enum: SOURCE, RELATED_ASSETS, DATA_MAPPING, CHILD_OF, EQUIVALENT_TO, REPLACES, CHILD_RELATIONSHIP_OF, EQUIVALENT_RELATIONSHIP] |
| **PageAssetLink** | [**PageAssetLink**](../Models/PageAssetLink.md)|  | |

### Return type

[**PageAssetLink**](../Models/PageAssetLink.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deletePage"></a>
# **deletePage**
> Object deletePage(page\_id)

Delete a knowledge page

    Deletes the knowledge page that matches the supplied ID, with its asset links. An owner may delete their own draft; anything else needs MODIFY (page manager) or MANAGE (domain admin) on the domain. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="deletePageAssetLink"></a>
# **deletePageAssetLink**
> Object deletePageAssetLink(page\_id, category, link\_id)

Delete a page asset link

    Deletes the link, following the page&#39;s edit rule: an owner may delete links of their own draft; otherwise MODIFY (page manager) or MANAGE (domain admin) on the domain is needed. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |
| **category** | [**AssetLinkCategory**](../Models/.md)|  | [default to null] [enum: SOURCE, RELATED_ASSETS, DATA_MAPPING, CHILD_OF, EQUIVALENT_TO, REPLACES, CHILD_RELATIONSHIP_OF, EQUIVALENT_RELATIONSHIP] |
| **link\_id** | **String**|  | [default to null] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getPage"></a>
# **getPage**
> Page getPage(page\_id)

Get a knowledge page

    A published page is readable by any authenticated principal; a draft by its owner and the domain&#39;s curators. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |

### Return type

[**Page**](../Models/Page.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getPageAssetLink"></a>
# **getPageAssetLink**
> PageAssetLink getPageAssetLink(page\_id, category, link\_id)

Get a page asset link

    Getting a link to a table needs access to the table, and the link returns the table&#39;s current full name. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |
| **category** | [**AssetLinkCategory**](../Models/.md)|  | [default to null] [enum: SOURCE, RELATED_ASSETS, DATA_MAPPING, CHILD_OF, EQUIVALENT_TO, REPLACES, CHILD_RELATIONSHIP_OF, EQUIVALENT_RELATIONSHIP] |
| **link\_id** | **String**|  | [default to null] |

### Return type

[**PageAssetLink**](../Models/PageAssetLink.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listPageAssetLinks"></a>
# **listPageAssetLinks**
> ListPageAssetLinksResponse listPageAssetLinks(page\_id, category, page\_size, page\_token)

List a page&#39;s asset links in a category

    OSS extension: lists the page&#39;s asset links in the category. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |
| **category** | [**AssetLinkCategory**](../Models/.md)|  | [default to null] [enum: SOURCE, RELATED_ASSETS, DATA_MAPPING, CHILD_OF, EQUIVALENT_TO, REPLACES, CHILD_RELATIONSHIP_OF, EQUIVALENT_RELATIONSHIP] |
| **page\_size** | **Integer**| From 1 to 100; omitted or 0 uses the default of 50. A negative value or one above 100 is rejected with an invalid parameter error. | [optional] [default to null] |
| **page\_token** | **String**|  | [optional] [default to null] |

### Return type

[**ListPageAssetLinksResponse**](../Models/ListPageAssetLinksResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listPages"></a>
# **listPages**
> ListPagesResponse listPages(page\_size, page\_token, filter)

List knowledge pages

    A published page is readable by any authenticated principal; a draft by its owner and the domain&#39;s curators. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_size** | **Integer**| From 1 to 100; omitted uses the default of 50. 0, a negative value, or one above 100 is rejected with an invalid parameter error. | [optional] [default to 50] |
| **page\_token** | **String**|  | [optional] [default to null] |
| **filter** | **String**| Filter by domain and state, joined with AND. OSS extension: also by page_type, applies_to, origin and destination, joined with AND, such as filter&#x3D;page_type &#x3D; \&quot;PROPERTY\&quot; AND applies_to &#x3D; \&quot;pages/{page_id}\&quot;. applies_to, origin and destination take a page resource name, pages/{page_id}, so a class&#39;s properties are applies_to &#x3D; its name, and its relationships are origin &#x3D; its name plus destination &#x3D; its name.  | [optional] [default to null] |

### Return type

[**ListPagesResponse**](../Models/ListPagesResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updatePage"></a>
# **updatePage**
> Page updatePage(page\_id, update\_mask, Page)

Update a knowledge page

    Updates the knowledge page that matches the supplied ID. An owner may edit their own draft. Editing someone else&#39;s page, publishing or unpublishing needs MODIFY (page manager) or MANAGE (domain admin) on the domain. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_id** | **String**|  | [default to null] |
| **update\_mask** | **String**| Comma-separated field names to update; wildcards are not accepted. The accepted paths are display_name, body, synonyms, description, state and owner_ids, plus the typed fields (datatype, applies_to, data_mapping, column, origin, destination, cardinality, axioms), which may be updated on a page of their type; the result must still be valid. A mask naming page_type is rejected with an invalid parameter error (400). A domain equal to the current domain is a no-op; other masked fields still apply. A different domain returns 400 INVALID_ARGUMENT with the message \&quot;moving a page to another domain isn&#39;t supported\&quot;.  | [default to null] |
| **Page** | [**Page**](../Models/Page.md)|  | |

### Return type

[**Page**](../Models/Page.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

