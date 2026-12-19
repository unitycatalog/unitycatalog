# GcpServiceAccountResponse
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **service\_account\_email** | **String** | The email of the Google Cloud service account. | [default to null] |
| **unity\_catalog\_service\_account\_email** | **String** | The service account email of the Unity Catalog server&#39;s Google Cloud Application Default Credentials, when resolved during credential creation. Grant this service account &#x60;roles/iam.serviceAccountTokenCreator&#x60; on &#x60;service_account_email&#x60;. Ordinary reads and updates reuse the previously resolved value without calling cloud metadata and return &#x60;null&#x60; when none has been resolved yet.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

