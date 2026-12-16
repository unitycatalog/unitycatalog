# DomainsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**createDomain**](DomainsApi.md#createDomain) | **POST** /domains | Create a domain |
| [**deleteDomain**](DomainsApi.md#deleteDomain) | **DELETE** /domains/{domain_id} | Delete a domain |
| [**getDomain**](DomainsApi.md#getDomain) | **GET** /domains/{domain_id} | Get a domain |
| [**listDomains**](DomainsApi.md#listDomains) | **GET** /domains | List domains |
| [**updateDomain**](DomainsApi.md#updateDomain) | **PATCH** /domains/{domain_id} | Update a domain |


<a name="createDomain"></a>
# **createDomain**
> Domain createDomain(CreateDomain, domain\_id)

Create a domain

    Creates a domain. The caller needs to be a metastore admin, or hold CREATE DOMAIN on the metastore. There is no tag-side check, and creating a domain sets no tags: an asset joins the domain when it carries a tag with the domain&#39;s tag_key, with any value or none, directly or on its schema or catalog. There are no subdomains: a body that sets parent_domain_id is rejected with INVALID_ARGUMENT (400) \&quot;subdomains aren&#39;t supported\&quot;. With authorization on, the caller gets MANAGE on the new domain. A draft domain stays visible to metastore admins only, its creator included. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **CreateDomain** | [**CreateDomain**](../Models/CreateDomain.md)|  | |
| **domain\_id** | **String**| Client-supplied ID matching ^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$. When absent, a UUID is assigned. | [optional] [default to null] |

### Return type

[**Domain**](../Models/Domain.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

<a name="deleteDomain"></a>
# **deleteDomain**
> Object deleteDomain(domain\_id, force)

Delete a domain

    Without force, deleting a domain that holds pages fails with FAILED_PRECONDITION. With force, it deletes the domain&#39;s pages and their asset links. If pages in another domain reference pages in this domain, deletion fails with FAILED_PRECONDITION and \&quot;Domain pages are referenced by N pages\&quot;. Deleting a domain removes every grant on it.

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **domain\_id** | **String**|  | [default to null] |
| **force** | **Boolean**| Delete the pages the domain holds as well. Without force, deleting a domain that holds pages fails with FAILED_PRECONDITION. With force, its pages (with their asset links) are deleted. It also fails with FAILED_PRECONDITION when pages in another domain reference pages in this domain.  | [optional] [default to false] |

### Return type

**Object**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="getDomain"></a>
# **getDomain**
> Domain getDomain(domain\_id)

Get a domain

    Reading a domain needs no privilege beyond authentication. A draft domain is visible only to a metastore admin, and looks absent (NOT_FOUND) to anyone else. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **domain\_id** | **String**|  | [default to null] |

### Return type

[**Domain**](../Models/Domain.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="listDomains"></a>
# **listDomains**
> ListDomainsResponse listDomains(page\_size, page\_token, parent\_domain\_id)

List domains

    Lists the domains the caller may see: a draft domain is visible only to a metastore admin, and is left out for anyone else. There are no subdomains, so a request with a parent_domain_id query parameter is rejected. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **page\_size** | **Integer**| 1–1000, default 1000 when omitted; values outside 1–1000 are 400.  | [optional] [default to 1000] |
| **page\_token** | **String**|  | [optional] [default to null] |
| **parent\_domain\_id** | **String**| Not supported: there are no subdomains. A request that sends it, with any value, is rejected with INVALID_ARGUMENT (400) \&quot;subdomains aren&#39;t supported\&quot;.  | [optional] [default to null] |

### Return type

[**ListDomainsResponse**](../Models/ListDomainsResponse.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="updateDomain"></a>
# **updateDomain**
> Domain updateDomain(domain\_id, update\_mask, UpdateDomain)

Update a domain

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **domain\_id** | **String**|  | [default to null] |
| **update\_mask** | **String**| Comma-separated fields to change: icon, subtitle, description or draft. A masked absent field is cleared. Naming tag_key, technical_owner_ids or business_owner_ids fails with an invalid parameter error (400); the tag key is immutable.  | [default to null] |
| **UpdateDomain** | [**UpdateDomain**](../Models/UpdateDomain.md)|  | |

### Return type

[**Domain**](../Models/Domain.md)

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

