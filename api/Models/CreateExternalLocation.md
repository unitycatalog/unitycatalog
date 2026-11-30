# CreateExternalLocation
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | Name of the external location. | [default to null] |
| **url** | **String** | Path URL of the external location. Cloud URLs must not contain a query or fragment. Azure abfs/abfss URLs must not contain percent escapes. Unsupported paths fail with INVALID_ARGUMENT.  | [default to null] |
| **credential\_name** | **String** | Name of the storage credential used with this location. | [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

