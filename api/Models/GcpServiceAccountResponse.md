# GcpServiceAccountResponse
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **service\_account\_email** | **String** | The email of the Google Cloud service account. | [default to null] |
| **unity\_catalog\_service\_account\_email** | **String** | The service account email of the Unity Catalog server&#39;s Google Cloud Application Default Credentials, when the server&#39;s credentials identify a service account. Grant this service account &#x60;roles/iam.serviceAccountTokenCreator&#x60; on &#x60;service_account_email&#x60;. Resolved lazily and cached for the process; &#x60;null&#x60; when the server&#39;s credentials do not identify a service account or when resolution fails on a read or update.  | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

