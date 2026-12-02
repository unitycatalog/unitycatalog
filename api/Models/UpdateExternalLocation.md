# UpdateExternalLocation
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **url** | **String** | Path URL of the external location. | [optional] [default to null] |
| **credential\_name** | **String** | Name of the storage credential used with this location. Setting it on an external location whose credential was force-deleted repairs the location. | [optional] [default to null] |
| **endpoint** | **String** | The new S3 API endpoint of the location, in the form described for &#x60;S3CompatibleEndpoint&#x60;. Allowed only on a location that has a stored &#x60;endpoint&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Left out, the stored value is kept. Changing it on a location in use needs &#x60;force&#x60; (see &#x60;updateExternalLocation&#x60;).  | [optional] [default to null] |
| **path\_style\_access** | **Boolean** | Whether requests to the location&#39;s &#x60;endpoint&#x60; name the bucket in the path rather than in the host name, as described for &#x60;S3PathStyleAccess&#x60;. Allowed only on a location that has a stored &#x60;endpoint&#x60;; otherwise the request fails with &#x60;INVALID_ARGUMENT&#x60;. Left out, the stored value is kept. Setting it to false needs a bucket name that is a host name label, as for a create.  | [optional] [default to null] |
| **comment** | **String** | User-provided free-form text description. | [optional] [default to null] |
| **owner** | **String** | Username of the new owner. The user must already exist. | [optional] [default to null] |
| **new\_name** | **String** | New name for the external location. | [optional] [default to null] |
| **force** | **Boolean** | Force a change of the url, endpoint or path_style_access even if the external location is in use. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

