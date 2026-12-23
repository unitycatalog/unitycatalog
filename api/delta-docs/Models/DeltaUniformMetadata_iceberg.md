# DeltaUniformMetadata_iceberg
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **metadata-location** | **String** | Iceberg metadata file location | [optional] [default to null] |
| **converted-delta-version** | **Long** | Delta version that was converted to Iceberg | [optional] [default to null] |
| **converted-delta-timestamp** | **Long** | Timestamp of the conversion, in epoch milliseconds, from year 1000 to 9999 (-30610224000000 to 253402300799999 inclusive) | [optional] [default to null] |
| **base-converted-delta-version** | **Long** | Delta version used as the base for incremental conversion. Must equal the table&#39;s current converted-delta-version, or the update is rejected with UpdateRequirementConflictException (409). Rejected at table creation. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

