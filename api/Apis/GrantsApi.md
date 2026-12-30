# GrantsApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**get**](GrantsApi.md#get) | **GET** /permissions/{securable_type}/{full_name} | Get permissions |
| [**update**](GrantsApi.md#update) | **PATCH** /permissions/{securable_type}/{full_name} | Update a permission |


<a name="get"></a>
# **get**
> PermissionsList get(securable\_type, full\_name, principal)

Get permissions

    Gets the permissions for a securable. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **securable\_type** | [**SecurableType**](../Models/.md)| Type of securable. This endpoint does not support shares or recipients. | [default to null] [enum: metastore, catalog, schema, table, function, volume, registered_model, external_location, credential, share, recipient] |
| **full\_name** | **String**| Full name of securable. | [default to null] |
| **principal** | **String**| If provided, only the permissions for the specified principal, a user&#39;s email, are returned. Grants to groups are not supported yet. A principal that names no user, or an empty one, returns NOT_FOUND, and a caller who can only see their own grants gets PERMISSION_DENIED for another principal.  | [optional] [default to null] |

### Return type

[**PermissionsList**](../Models/PermissionsList.md)

### Authorization

See the [authentication requirements](../README.md#documentation-for-authorization).

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

<a name="update"></a>
# **update**
> PermissionsList update(securable\_type, full\_name, UpdatePermissions)

Update a permission

    Updates the permissions for a securable. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **securable\_type** | [**SecurableType**](../Models/.md)| Type of securable. This endpoint does not support shares or recipients. | [default to null] [enum: metastore, catalog, schema, table, function, volume, registered_model, external_location, credential, share, recipient] |
| **full\_name** | **String**| Full name of securable. | [default to null] |
| **UpdatePermissions** | [**UpdatePermissions**](../Models/UpdatePermissions.md)|  | [optional] |

### Return type

[**PermissionsList**](../Models/PermissionsList.md)

### Authorization

See the [authentication requirements](../README.md#documentation-for-authorization).

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

