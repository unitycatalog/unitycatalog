# S3CompatibleAccessKeyRequest
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **access\_key\_id** | **String** | The access key ID. | [default to null] |
| **secret\_access\_key** | **String** | The secret access key. Write-only; never returned. | [default to null] |
| **sts\_endpoint** | **String** | STS endpoint of the storage to call AssumeRole on, for example &#x60;https://minio.example.com:9000&#x60;: &#x60;http[s]://host[:port]&#x60;, without a path (not even a trailing &#x60;/&#x60;), user info, a query or a fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. Stored with the scheme and host in lowercase. Allowed only with &#x60;role_arn&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Absent when not set: AssumeRole then goes to the &#x60;endpoint&#x60; of the external location covering the requested path.  | [optional] [default to null] |
| **role\_arn** | **String** | The ARN of the role to assume, for example &#x60;arn:aws:iam:::role/uc-tables&#x60;, or a Pure Resource Name (&#x60;prn:&#x60;) for storage such as Everpure FlashBlade, for example &#x60;prn::iam:array-id/local:obj-account-id/1:role/uc-tables&#x60;; storage that ignores the role, such as MinIO, still needs an &#x60;arn:&#x60; value. Unity Catalog sends it unchanged as AssumeRole&#39;s &#x60;RoleArn&#x60;; a value that is neither an &#x60;arn:&#x60; nor a &#x60;prn:&#x60; of the form &#x60;prn:&lt;partition&gt;:&lt;service&gt;:&lt;array&gt;:&lt;account&gt;:&lt;resource&gt;&#x60; (with non-empty service and resource, and without &#x60;*&#x60;, &#x60;?&#x60;, or &#x60;$&#x60; in partition, array, or account) fails with &#x60;INVALID_ARGUMENT&#x60;. When set, the key pair signs AssumeRole on the storage&#39;s STS, and Unity Catalog vends the resulting short-lived credentials scoped to the requested path and privilege, using matching &#x60;prn:&#x60; S3 resources in the session policy for a &#x60;prn:&#x60; role. AssumeRole is signed with the region the server detects for the requested path&#39;s bucket.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

