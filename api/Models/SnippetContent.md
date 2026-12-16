# SnippetContent
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **display\_name** | **String** | The snippet&#39;s title, at most 200 UTF-16 code units (a supplementary character counts as 2). Required. Trimmed; a single line with no control characters.  | [default to null] |
| **body** | **String** | The body of the snippet, in Markdown, at most 32 KiB of UTF-8. Optional. | [optional] [default to null] |
| **synonyms** | **List** | At most 50 alternate names, each 1-200 UTF-16 code units per value (a supplementary character counts as 2). Optional. | [optional] [default to null] |
| **asset\_links** | [**List**](SnippetAssetLink.md) | The assets the content was extracted from (SOURCE links) and describes (RELATED_ASSETS links), from 0 to 50. A snippet may link no assets.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

