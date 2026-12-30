# UpdateCredentialRequest
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **comment** | **String** | Comment associated with the credential. | [optional] [default to null] |
| **owner** | **String** | Username of the new owner. The user must already exist. | [optional] [default to null] |
| **aws\_iam\_role** | [**AwsIamRoleRequest**](AwsIamRoleRequest.md) |  | [optional] [default to null] |
| **s3\_compatible\_access\_key** | [**S3CompatibleAccessKeyRequest**](S3CompatibleAccessKeyRequest.md) |  | [optional] [default to null] |
| **gcp\_service\_account\_key** | [**GcpServiceAccountKeyRequest**](GcpServiceAccountKeyRequest.md) |  | [optional] [default to null] |
| **gcp\_service\_account** | [**GcpServiceAccountRequest**](GcpServiceAccountRequest.md) |  | [optional] [default to null] |
| **new\_name** | **String** | New name for the credential. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

