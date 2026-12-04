# UpdateExternalLocation
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **url** | **String** | Path URL of the external location. Cloud URLs must not contain a query or fragment. Azure abfs/abfss URLs must not contain percent escapes or raw non-ASCII characters (for example, café). Unsupported paths fail with INVALID_ARGUMENT.  | [optional] [default to null] |
| **credential\_name** | **String** | Name of the storage credential used with this location. Setting it on an external location whose credential was force-deleted repairs the location. | [optional] [default to null] |
| **endpoint** | **String** | S3 API endpoint of the S3-compatible storage an external location is on, in the form &#x60;http[s]://host[:port]&#x60;, for example &#x60;https://minio.example.com:9000&#x60;. It has at most 2048 characters, and no path (not even a trailing &#x60;/&#x60;), user info, query or fragment; other values fail with &#x60;INVALID_ARGUMENT&#x60;. Stored, returned and vended with the scheme and host in lowercase. A location has an endpoint exactly when it is on S3-compatible storage: creating a location with an &#x60;s3_compatible_access_key&#x60; credential requires one, and any other location is refused one. A location keeps its endpoint when its credential is force-deleted, and an update that leaves it out keeps the stored one (see &#x60;updateExternalLocation&#x60;, also for when changing it needs &#x60;force&#x60;). Credential vending returns it in &#x60;external_location_settings&#x60;, with the region and addressing style engines need to reach the storage.  | [optional] [default to null] |
| **path\_style\_access** | **Boolean** | Whether requests to the location&#39;s &#x60;endpoint&#x60; name the bucket in the path rather than in the host name, as described for &#x60;S3PathStyleAccess&#x60;. Allowed only on a location that has a stored &#x60;endpoint&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Left out, the stored value is kept. Setting it to false needs a bucket name that is a host name label, as for a create.  | [optional] [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **owner** | **String** | Username of the new owner. The user must already exist. | [optional] [default to null] |
| **new\_name** | **String** | New name for the external location. | [optional] [default to null] |
| **force** | **Boolean** | Force a change of the url, endpoint or path_style_access even if the external location is in use. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

