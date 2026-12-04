# CreateCatalog
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | Name of catalog. | [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **properties** | **Map** | A map of key-value properties attached to the securable. | [optional] [default to null] |
| **storage\_root** | **String** | Storage root URL for managed storage location of catalog. Example: s3://bucket/ucroot. Local file URLs must use canonical path escapes. Cloud URLs must not contain a query or fragment. Azure abfs/abfss URLs must not contain percent escapes or raw non-ASCII characters (for example, café). Unsupported paths fail with INVALID_ARGUMENT.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

