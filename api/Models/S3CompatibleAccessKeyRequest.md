# S3CompatibleAccessKeyRequest
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **access\_key\_id** | **String** | The access key ID. | [default to null] |
| **secret\_access\_key** | **String** | The secret access key. Write-only; never returned. | [default to null] |
| **sts\_endpoint** | **String** | STS endpoint of the storage to call AssumeRole on, for example &#x60;https://minio.example.com:9000&#x60;: &#x60;http[s]://host[:port]&#x60;, without a path (not even a trailing &#x60;/&#x60;), user info, a query or a fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. Stored with the scheme and host in lowercase. Allowed only with &#x60;role_arn&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Absent when not set: AssumeRole then goes to the &#x60;endpoint&#x60; of the external location covering the requested path.  | [optional] [default to null] |
| **role\_arn** | **String** | The ARN of the role to assume, for example &#x60;arn:aws:iam:::role/uc-tables&#x60;; storage that ignores the role, such as MinIO, still needs an ARN-shaped value. Unity Catalog sends it unchanged as AssumeRole&#39;s &#x60;RoleArn&#x60;; a value that does not start with &#x60;arn:&#x60; fails with &#x60;INVALID_ARGUMENT&#x60;. When set, the key pair signs AssumeRole on the storage&#39;s STS, and Unity Catalog vends the resulting short-lived credentials scoped to the requested path and privilege. AssumeRole is signed with the region the server detects for the requested path&#39;s bucket.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

