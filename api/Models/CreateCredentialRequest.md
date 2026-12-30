# CreateCredentialRequest
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | The credential name. The name must be unique within the metastore. | [default to null] |
| **comment** | **String** | Comment associated with the credential. | [optional] [default to null] |
| **aws\_iam\_role** | [**AwsIamRoleRequest**](AwsIamRoleRequest.md) |  | [optional] [default to null] |
| **s3\_compatible\_access\_key** | [**S3CompatibleAccessKeyRequest**](S3CompatibleAccessKeyRequest.md) |  | [optional] [default to null] |
| **gcp\_service\_account\_key** | [**GcpServiceAccountKeyRequest**](GcpServiceAccountKeyRequest.md) |  | [optional] [default to null] |
| **gcp\_service\_account** | [**GcpServiceAccountRequest**](GcpServiceAccountRequest.md) |  | [optional] [default to null] |
| **azure\_service\_principal** | [**AzureServicePrincipalRequest**](AzureServicePrincipalRequest.md) |  | [optional] [default to null] |
| **purpose** | [**CredentialPurpose**](CredentialPurpose.md) |  | [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

