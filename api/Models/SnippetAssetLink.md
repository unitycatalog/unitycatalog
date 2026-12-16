# SnippetAssetLink
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **category** | [**AssetLinkCategory**](AssetLinkCategory.md) |  | [default to null] |
| **asset\_type** | [**SnippetAssetType**](SnippetAssetType.md) |  | [default to null] |
| **asset\_scope\_id** | **String** | The metastore ID, for every asset type. Always set on output. A merge item may omit it, and the server fills it in; a value other than this metastore&#39;s ID is INVALID_ARGUMENT.  | [optional] [default to null] |
| **asset\_id** | **String** | The linked asset. For UC tables, the full name or UUID on input and the current full name on output; for external assets, an absolute http(s) URL of at most 2048 UTF-16 code units (a supplementary character counts as 2). Required.  | [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

