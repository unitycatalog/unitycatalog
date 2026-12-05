# S3CompatibleSettings
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **endpoint** | **String** | The S3 API endpoint to send requests for the path to: the &#x60;endpoint&#x60; of the external location covering it.  | [optional] [default to null] |
| **region** | **String** | The region to sign S3 requests with. Unity Catalog asks the storage for the bucket&#39;s region, and uses &#x60;us-east-1&#x60; if it does not say.  | [optional] [default to null] |
| **path\_style\_access** | **Boolean** | Whether requests name the bucket in the path rather than in the host name, as the external location says; always set. A client that finds it missing uses virtual-hosted requests.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

