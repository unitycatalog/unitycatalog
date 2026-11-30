# UpdateExternalLocation
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **url** | **String** | Path URL of the external location. | [optional] [default to null] |
| **credential\_name** | **String** | Name of the storage credential used with this location. Setting it on an external location whose credential was force-deleted repairs the location. | [optional] [default to null] |
| **endpoint** | **String** | S3 API endpoint of the S3-compatible storage the external location is on, for example &#x60;https://minio.example.com:9000&#x60;: &#x60;http[s]://host[:port]&#x60;, of at most 2048 characters, and without a path (not even a trailing &#x60;/&#x60;), user info, a query or a fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. Set exactly when the location&#39;s credential is &#x60;s3_compatible_access_key&#x60;. Credential vending returns it in &#x60;external_location_settings&#x60;, with the region and addressing style engines need to reach the storage.  | [optional] [default to null] |
| **path\_style\_access** | **Boolean** | Whether requests to the &#x60;endpoint&#x60; of an external location name the bucket in the path (&#x60;&lt;endpoint&gt;/&lt;bucket&gt;/&lt;key&gt;&#x60;) rather than in the host name (&#x60;&lt;bucket&gt;.&lt;endpoint host&gt;/&lt;key&gt;&#x60;, virtual-hosted). Self-hosted storage usually serves only path-style requests, while some hosted services accept only virtual-hosted ones. Allowed only with an &#x60;endpoint&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. A create without it is virtual-hosted, an update without it keeps the stored value, and a location with an &#x60;endpoint&#x60; always returns it. Virtual-hosted requests put the bucket in the host name, so the bucket name must then be a host name label: 3 to 63 lowercase letters, digits and hyphens, starting and ending with a letter or digit. A dot is not allowed, since it breaks wildcard TLS certificates. Creating or updating a virtual-hosted location whose bucket does not qualify fails with &#x60;INVALID_ARGUMENT&#x60;.  | [optional] [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **owner** | **String** | Username of the new owner. The user must already exist. | [optional] [default to null] |
| **new\_name** | **String** | New name for the external location. | [optional] [default to null] |
| **force** | **Boolean** | Force a change of the url, endpoint or path_style_access even if the external location is in use. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

