# Domain
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | Resource name, domains/{domain_id}. | [optional] [default to null] |
| **domain\_id** | **String** |  | [optional] [default to null] |
| **tag\_key** | **String** | The bound free-form tag key. Immutable, and unique across domains. See CreateDomain.tag_key for the key&#39;s rules.  | [optional] [default to null] |
| **effective\_draft** | **Boolean** | The stored draft flag; domains have no subdomains. | [optional] [default to null] |
| **icon** | [**DomainIcon**](DomainIcon.md) |  | [optional] [default to null] |
| **subtitle** | **String** | At most 280 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **description** | **String** | At most 4096 UTF-16 code units (a supplementary character counts as 2). | [optional] [default to null] |
| **create\_time** | **String** | Creation time in RFC 3339 format. | [optional] [default to null] |
| **update\_time** | **String** | Update time in RFC 3339 format. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

