# GenerateTemporaryPathCredential
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **url** | **String** | URL of the storage path for which temporary credentials are generated. Cloud URLs must not contain a query or fragment. Stored Azure abfs/abfss paths may use canonical percent escapes, such as %20, but escapes that change path segments or give one path another spelling are rejected. Unsupported paths fail with INVALID_ARGUMENT, including when authorization is disabled.  | [default to null] |
| **operation** | [**PathOperation**](PathOperation.md) |  | [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

