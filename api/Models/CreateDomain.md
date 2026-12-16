# CreateDomain
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **tag\_key** | **String** | The free-form tag key the domain binds: 1 to 256 UTF-16 code units (a supplementary character counts as 2), case-sensitive, with no control characters and no leading or trailing whitespace, no &#39;/&#39;, and no reserved &#39;system.&#39; or &#39;uc.&#39; prefix. The key need not be in use already; it is unique across domains and immutable. Creating the domain sets no tags.  | [default to null] |
| **draft** | **Boolean** |  | [optional] [default to false] |
| **icon** | [**DomainIcon**](DomainIcon.md) |  | [optional] [default to null] |
| **subtitle** | **String** | At most 280 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **description** | **String** | At most 4096 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **technical\_owner\_ids** | **List** | Accepted but ignored. | [optional] [default to null] |
| **business\_owner\_ids** | **List** | Accepted but ignored. | [optional] [default to null] |
| **parent\_domain\_id** | **String** | Not supported: there are no subdomains. A create that sets it is rejected with INVALID_ARGUMENT (400) \&quot;subdomains aren&#39;t supported\&quot;.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

