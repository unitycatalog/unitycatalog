# ExternalLocationInfo
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **browse\_only** | **Boolean** | True when the response contains only discovery metadata authorized by BROWSE. | [optional] [default to null] |
| **name** | **String** | Name of the external location. | [optional] [default to null] |
| **id** | **String** | Unique identifier for the external location. | [optional] [default to null] |
| **url** | **String** | Path URL of the external location. | [optional] [default to null] |
| **credential\_name** | **String** | Name of the storage credential used with this location. Omitted when the credential no longer exists, for example after it was force-deleted. Updating the external location with a new credential_name repairs it. | [optional] [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **owner** | **String** | The owner of the external location. | [optional] [default to null] |
| **credential\_id** | **String** | Unique ID of the location&#39;s storage credential. | [optional] [default to null] |
| **endpoint** | **String** | S3 API endpoint of the S3-compatible storage an external location is on, in the form &#x60;http[s]://host[:port]&#x60;, for example &#x60;https://minio.example.com:9000&#x60;. It has at most 2048 characters, and no path (not even a trailing &#x60;/&#x60;), user info, query or fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. Stored, returned and vended with the scheme and host in lowercase. A location has an endpoint exactly when it is on S3-compatible storage: creating a location with an &#x60;s3_compatible_access_key&#x60; credential requires one, and any other location is refused one. A location keeps its endpoint when its credential is force-deleted, and an update that leaves it out keeps the stored one (see &#x60;updateExternalLocation&#x60;, also for when changing it needs &#x60;force&#x60;). Credential vending returns it in &#x60;external_location_settings&#x60;, with the region and addressing style engines need to reach the storage.  | [optional] [default to null] |
| **path\_style\_access** | **Boolean** | Whether requests to the &#x60;endpoint&#x60; of an external location name the bucket in the path (&#x60;&lt;endpoint&gt;/&lt;bucket&gt;/&lt;key&gt;&#x60;) rather than in the host name (&#x60;&lt;bucket&gt;.&lt;endpoint host&gt;/&lt;key&gt;&#x60;, virtual-hosted). Self-hosted storage usually serves only path-style requests, while some hosted services accept only virtual-hosted ones. Allowed only with an &#x60;endpoint&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Left out, the location is virtual-hosted. A location with an &#x60;endpoint&#x60; always returns it, except in a &#x60;browse_only&#x60; response, which leaves out both. Virtual-hosted requests put the bucket in the host name, so the bucket name must then be a host name label: 3 to 63 lowercase letters, digits and hyphens, starting and ending with a letter or digit. A dot is not allowed, since it breaks wildcard TLS certificates. Creating or updating a virtual-hosted location whose bucket does not qualify fails with &#x60;INVALID_ARGUMENT&#x60;.  | [optional] [default to null] |
| **created\_at** | **Long** | Time at which this external location was created, in epoch milliseconds. | [optional] [default to null] |
| **created\_by** | **String** | Username of external location creator. | [optional] [default to null] |
| **updated\_at** | **Long** | Time at which external location this was last modified, in epoch milliseconds. | [optional] [default to null] |
| **updated\_by** | **String** | Username of user who last modified the external location. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

