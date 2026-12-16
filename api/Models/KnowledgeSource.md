# KnowledgeSource
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | The resource name of the source, sources/{source_id}, with a server-assigned UUID. Output only.  | [optional] [default to null] |
| **display\_name** | **String** | A display name for the source, at most 200 UTF-16 code units (a supplementary character counts as 2). Required. | [optional] [default to null] |
| **description** | **String** | A description of the source, at most 4096 UTF-16 code units (a supplementary character counts as 2). Optional. | [optional] [default to null] |
| **max\_merge\_items** | **Integer** | The most items this server accepts in one merge, at most 1000. Output only. | [optional] [default to null] |
| **latest\_run** | [**SyncRun**](SyncRun.md) |  | [optional] [default to null] |
| **create\_time** | **String** | The creation time of the source, in RFC 3339 format. Output only. | [optional] [default to null] |
| **update\_time** | **String** | The last update time of the source, in RFC 3339 format. Output only. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

