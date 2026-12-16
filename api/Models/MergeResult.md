# MergeResult
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **external\_id** | **String** | The producer&#39;s key of the item, at most 512 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **name** | **String** | The resource name of the created, replaced or unchanged snippet, snippets/{snippet_id}. For a stale item, the currently stored snippet, whose content_hash is returned too. Absent, with content_hash, when the item was not attempted or failed.  | [optional] [default to null] |
| **content\_hash** | **String** | The hash of the stored content fields. | [optional] [default to null] |
| **outcome** | [**MergeOutcome**](MergeOutcome.md) |  | [optional] [default to null] |
| **error\_code** | **String** | The error code, when the outcome is FAILED. | [optional] [default to null] |
| **message** | **String** | A message describing the failure, when the outcome is FAILED. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

