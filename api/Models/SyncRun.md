# SyncRun
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | The resource name of the run, sources/{source_id}/runs/{run_id}. Output only.  | [optional] [default to null] |
| **run\_id** | **String** | The run&#39;s identifier, a string holding an integer larger than any earlier run of the source. Output only.  | [optional] [default to null] |
| **state** | [**SyncRunState**](SyncRunState.md) |  | [optional] [default to null] |
| **created\_count** | **Integer** | The count of distinct external IDs the run created. Output only. | [optional] [default to null] |
| **replaced\_count** | **Integer** | The count of distinct external IDs the run replaced. Output only. | [optional] [default to null] |
| **unchanged\_count** | **Integer** | The count of distinct external IDs the run left unchanged. Output only. | [optional] [default to null] |
| **failed\_count** | **Integer** | The count of distinct external IDs whose items failed in the run. Output only. | [optional] [default to null] |
| **dropped\_count** | **Integer** | The count of the source&#39;s earlier records the run dropped because the run didn&#39;t resend them. Output only.  | [optional] [default to null] |
| **create\_time** | **String** | The creation time of the run, in RFC 3339 format. Output only. | [optional] [default to null] |
| **finish\_time** | **String** | The finish time of the run, in RFC 3339 format. Output only. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

