# EntityTagAssignment
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **entity\_type** | **String** | The type of the entity: catalogs, schemas, tables, columns or volumes.  | [default to null] |
| **entity\_name** | **String** | The fully qualified name of the entity. A column is named by its table&#39;s full name and the column name, for example main.default.customer_data.phone.  | [default to null] |
| **tag\_key** | **String** | The key of the tag. At most 256 characters. It cannot contain any of the characters . , - &#x3D; / : and cannot start or end with a space.  | [default to null] |
| **tag\_value** | **String** | The value of the tag. At most 256 characters. It cannot start or end with a space. Omit it on create for a key-only tag, which is returned with the value \&quot;\&quot;.  | [optional] [default to null] |
| **update\_time** | **String** | Output only. The time of the assignment&#39;s last change, as an RFC 3339 timestamp in UTC.  | [optional] [default to null] |
| **updated\_by** | **String** | Output only. The principal that made the assignment&#39;s last change. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

