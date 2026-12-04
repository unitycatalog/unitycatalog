# CreateVolumeRequestContent
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **catalog\_name** | **String** | The name of the catalog where the schema and the volume are | [default to null] |
| **schema\_name** | **String** | The name of the schema where the volume is | [default to null] |
| **name** | **String** | The name of the volume | [default to null] |
| **volume\_type** | [**VolumeType**](VolumeType.md) |  | [default to null] |
| **comment** | **String** | The comment attached to the volume | [optional] [default to null] |
| **storage\_location** | **String** | Storage location for an external volume. Local file URLs must use canonical path escapes. Cloud URLs must not contain a query or fragment. Azure abfs/abfss URLs must not contain percent escapes or raw non-ASCII characters (for example, café). Unsupported paths fail with INVALID_ARGUMENT.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

