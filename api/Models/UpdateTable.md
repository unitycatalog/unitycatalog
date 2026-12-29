# UpdateTable
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **new\_name** | **String** | New name for the table or view. | [optional] [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **properties** | **Map** | A map of key-value properties attached to the securable. A key has at most 255 characters, counting an emoji or another character outside the Basic Multilingual Plane as two, and no key or value can contain the NUL character (U+0000). | [optional] [default to null] |
| **columns** | [**List**](ColumnInfo.md) | The array of __ColumnInfo__ definitions of the table&#39;s columns. | [optional] [default to null] |
| **view\_definition** | **String** | Definition text for the view. | [optional] [default to null] |
| **view\_dependencies** | [**DependencyList**](DependencyList.md) |  | [optional] [default to null] |
| **owner** | **String** | Username of the new owner. Only a metastore admin can transfer a view to another user. | [optional] [default to null] |
| **expected\_updated\_at** | **Long** | The __updated_at__ of the table or view that this update is based on, in epoch milliseconds, or its __created_at__ if it has no __updated_at__. If the stored value differs, the update fails with UPDATE_REQUIREMENT_CONFLICT and changes nothing. If omitted, the update is applied unconditionally. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

