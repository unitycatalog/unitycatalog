# Snippet
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | The resource name of the snippet, snippets/{snippet_id}, with a server-assigned UUID. New content gets a new name. Output only.  | [optional] [default to null] |
| **display\_name** | **String** | The snippet&#39;s title, at most 200 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **body** | **String** | The body of the snippet, in Markdown, at most 32 KiB of UTF-8. Optional. | [optional] [default to null] |
| **synonyms** | **List** | At most 50 alternate names, each 1-200 UTF-16 code units per value (a supplementary character counts as 2). Optional. | [optional] [default to null] |
| **asset\_links** | [**List**](SnippetAssetLink.md) | The assets the content was extracted from (SOURCE links) and describes (RELATED_ASSETS links), from 0 to 50. A snippet may link no assets.  | [optional] [default to null] |
| **domains** | **List** | The domains (domains/{domain_id}) that the snippet&#39;s linked tables are in. Computed when read. Output only.  | [optional] [default to null] |
| **source** | **String** | The knowledge source (sources/{source_id}) that produced the snippet. Output only. | [optional] [default to null] |
| **external\_id** | **String** | The producer&#39;s key for the snippet, at most 512 UTF-16 code units (a supplementary character counts as 2). Output only. | [optional] [default to null] |
| **source\_update\_time** | **String** | When the content last changed at its source, in RFC 3339 format, as the producer reported. Output only. | [optional] [default to null] |
| **content\_hash** | **String** | Lowercase hex SHA-256 of the RFC 8785 canonical JSON of the content fields (display_name, body, synonyms and asset_links, the links in a canonical order). UC table links are hashed by table UUID, so the hash survives a rename. Output only.  | [optional] [default to null] |
| **create\_time** | **String** | The creation time of the snippet, in RFC 3339 format. Snippets don&#39;t change, so there is no update time. Output only.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

