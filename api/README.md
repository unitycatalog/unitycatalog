# Documentation for Unity Catalog API

<a name="documentation-for-api-endpoints"></a>
## Documentation for API Endpoints

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Class | Method | HTTP request | Description |
|------------ | ------------- | ------------- | -------------|
| *CatalogsApi* | [**createCatalog**](Apis/CatalogsApi.md#createcatalog) | **POST** /catalogs | Create a catalog |
*CatalogsApi* | [**deleteCatalog**](Apis/CatalogsApi.md#deletecatalog) | **DELETE** /catalogs/{name} | Delete a catalog |
*CatalogsApi* | [**getCatalog**](Apis/CatalogsApi.md#getcatalog) | **GET** /catalogs/{name} | Get a catalog |
*CatalogsApi* | [**listCatalogs**](Apis/CatalogsApi.md#listcatalogs) | **GET** /catalogs | List catalogs |
*CatalogsApi* | [**updateCatalog**](Apis/CatalogsApi.md#updatecatalog) | **PATCH** /catalogs/{name} | Update a catalog |
| *CredentialsApi* | [**createCredential**](Apis/CredentialsApi.md#createcredential) | **POST** /credentials | Create a credential |
*CredentialsApi* | [**deleteCredential**](Apis/CredentialsApi.md#deletecredential) | **DELETE** /credentials/{name} | Delete a credential |
*CredentialsApi* | [**getCredential**](Apis/CredentialsApi.md#getcredential) | **GET** /credentials/{name} | Get a credential |
*CredentialsApi* | [**listCredentials**](Apis/CredentialsApi.md#listcredentials) | **GET** /credentials | List credentials |
*CredentialsApi* | [**updateCredential**](Apis/CredentialsApi.md#updatecredential) | **PATCH** /credentials/{name} | Update a credential |
| *DeltaCommitsApi* | [**commit**](Apis/DeltaCommitsApi.md#commit) | **POST** /delta/preview/commits | Commit changes to a specified Delta table. The server has a limit defined in config on how many unbackfilled commits it can hold. Clients are expected to do active backfill of the commit after committing to UC. So in most cases the number of unbackfilled commits should be close to zero or one. But if clients misbehave and unbackfilled commits accumulate beyond the limit, server will reject further commits until more backfill is done. Replaying an already-accepted commit (same version and file-name) is an idempotent no-op that returns 200, so a client that lost the response can safely resend. WARNING: This API is experimental and may change in future versions.  |
*DeltaCommitsApi* | [**getCommits**](Apis/DeltaCommitsApi.md#getcommits) | **GET** /delta/preview/commits | List unbackfilled Delta table commits. WARNING: This API is experimental and may change in future versions.  |
| *DomainsApi* | [**createDomain**](Apis/DomainsApi.md#createdomain) | **POST** /domains | Create a domain |
*DomainsApi* | [**deleteDomain**](Apis/DomainsApi.md#deletedomain) | **DELETE** /domains/{domain_id} | Delete a domain |
*DomainsApi* | [**getDomain**](Apis/DomainsApi.md#getdomain) | **GET** /domains/{domain_id} | Get a domain |
*DomainsApi* | [**listDomains**](Apis/DomainsApi.md#listdomains) | **GET** /domains | List domains |
*DomainsApi* | [**updateDomain**](Apis/DomainsApi.md#updatedomain) | **PATCH** /domains/{domain_id} | Update a domain |
| *ExternalLocationsApi* | [**createExternalLocation**](Apis/ExternalLocationsApi.md#createexternallocation) | **POST** /external-locations | Create an external location |
*ExternalLocationsApi* | [**deleteExternalLocation**](Apis/ExternalLocationsApi.md#deleteexternallocation) | **DELETE** /external-locations/{name} | Delete an external location |
*ExternalLocationsApi* | [**getExternalLocation**](Apis/ExternalLocationsApi.md#getexternallocation) | **GET** /external-locations/{name} | Get an external location |
*ExternalLocationsApi* | [**listExternalLocations**](Apis/ExternalLocationsApi.md#listexternallocations) | **GET** /external-locations | List external locations |
*ExternalLocationsApi* | [**updateExternalLocation**](Apis/ExternalLocationsApi.md#updateexternallocation) | **PATCH** /external-locations/{name} | Update an external location |
| *FunctionsApi* | [**createFunction**](Apis/FunctionsApi.md#createfunction) | **POST** /functions | Create a function. WARNING: This API is experimental and will change in future versions.  |
*FunctionsApi* | [**deleteFunction**](Apis/FunctionsApi.md#deletefunction) | **DELETE** /functions/{name} | Delete a function |
*FunctionsApi* | [**getFunction**](Apis/FunctionsApi.md#getfunction) | **GET** /functions/{name} | Get a function |
*FunctionsApi* | [**listFunctions**](Apis/FunctionsApi.md#listfunctions) | **GET** /functions | List functions |
*FunctionsApi* | [**updateFunction**](Apis/FunctionsApi.md#updatefunction) | **PATCH** /functions/{name} | Update a function owner |
| *GrantsApi* | [**get**](Apis/GrantsApi.md#get) | **GET** /permissions/{securable_type}/{full_name} | Get permissions |
*GrantsApi* | [**update**](Apis/GrantsApi.md#update) | **PATCH** /permissions/{securable_type}/{full_name} | Update a permission |
| *KnowledgeExportApi* | [**exportKnowledge**](Apis/KnowledgeExportApi.md#exportknowledge) | **GET** /knowledge/export | Export the knowledge catalog as Turtle |
| *KnowledgeSourcesApi* | [**createKnowledgeSource**](Apis/KnowledgeSourcesApi.md#createknowledgesource) | **POST** /knowledge/sources | Create a knowledge source |
*KnowledgeSourcesApi* | [**deleteKnowledgeSource**](Apis/KnowledgeSourcesApi.md#deleteknowledgesource) | **DELETE** /knowledge/sources/{source_id} | Delete a knowledge source |
*KnowledgeSourcesApi* | [**finishSyncRun**](Apis/KnowledgeSourcesApi.md#finishsyncrun) | **POST** /knowledge/sources/{source_id}/runs/{run_id}/finish | Finish a sync run |
*KnowledgeSourcesApi* | [**getKnowledgeSource**](Apis/KnowledgeSourcesApi.md#getknowledgesource) | **GET** /knowledge/sources/{source_id} | Get a knowledge source |
*KnowledgeSourcesApi* | [**listKnowledgeSources**](Apis/KnowledgeSourcesApi.md#listknowledgesources) | **GET** /knowledge/sources | List knowledge sources |
*KnowledgeSourcesApi* | [**mergeKnowledgeSourceItems**](Apis/KnowledgeSourcesApi.md#mergeknowledgesourceitems) | **POST** /knowledge/sources/{source_id}/merge | Merge knowledge items into a running sync run |
*KnowledgeSourcesApi* | [**startSyncRun**](Apis/KnowledgeSourcesApi.md#startsyncrun) | **POST** /knowledge/sources/{source_id}/runs | Start a sync run |
*KnowledgeSourcesApi* | [**updateKnowledgeSource**](Apis/KnowledgeSourcesApi.md#updateknowledgesource) | **PATCH** /knowledge/sources/{source_id} | Update a knowledge source |
| *MetastoresApi* | [**summary**](Apis/MetastoresApi.md#summary) | **GET** /metastore_summary | Get metastore summary |
| *ModelVersionsApi* | [**createModelVersion**](Apis/ModelVersionsApi.md#createmodelversion) | **POST** /models/versions | Create a model version.  |
*ModelVersionsApi* | [**deleteModelVersion**](Apis/ModelVersionsApi.md#deletemodelversion) | **DELETE** /models/{full_name}/versions/{version} | Delete a model version |
*ModelVersionsApi* | [**finalizeModelVersion**](Apis/ModelVersionsApi.md#finalizemodelversion) | **PATCH** /models/{full_name}/versions/{version}/finalize | Finalize a model version |
*ModelVersionsApi* | [**getModelVersion**](Apis/ModelVersionsApi.md#getmodelversion) | **GET** /models/{full_name}/versions/{version} | Get a model version |
*ModelVersionsApi* | [**listModelVersions**](Apis/ModelVersionsApi.md#listmodelversions) | **GET** /models/{full_name}/versions | List model versions of the specified registered model. |
*ModelVersionsApi* | [**updateModelVersion**](Apis/ModelVersionsApi.md#updatemodelversion) | **PATCH** /models/{full_name}/versions/{version} | Update a model version |
| *PagesApi* | [**createPage**](Apis/PagesApi.md#createpage) | **POST** /knowledge/pages | Create a knowledge page |
*PagesApi* | [**createPageAssetLink**](Apis/PagesApi.md#createpageassetlink) | **POST** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links | Create a page asset link |
*PagesApi* | [**deletePage**](Apis/PagesApi.md#deletepage) | **DELETE** /knowledge/pages/{page_id} | Delete a knowledge page |
*PagesApi* | [**deletePageAssetLink**](Apis/PagesApi.md#deletepageassetlink) | **DELETE** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id} | Delete a page asset link |
*PagesApi* | [**getPage**](Apis/PagesApi.md#getpage) | **GET** /knowledge/pages/{page_id} | Get a knowledge page |
*PagesApi* | [**getPageAssetLink**](Apis/PagesApi.md#getpageassetlink) | **GET** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id} | Get a page asset link |
*PagesApi* | [**listPageAssetLinks**](Apis/PagesApi.md#listpageassetlinks) | **GET** /knowledge/pages/{page_id}/asset-link-categories/{category}/asset-links | List a page's asset links in a category |
*PagesApi* | [**listPages**](Apis/PagesApi.md#listpages) | **GET** /knowledge/pages | List knowledge pages |
*PagesApi* | [**updatePage**](Apis/PagesApi.md#updatepage) | **PATCH** /knowledge/pages/{page_id} | Update a knowledge page |
| *RegisteredModelsApi* | [**createRegisteredModel**](Apis/RegisteredModelsApi.md#createregisteredmodel) | **POST** /models | Create a model. WARNING: This API is experimental and will change in future versions.  |
*RegisteredModelsApi* | [**deleteRegisteredModel**](Apis/RegisteredModelsApi.md#deleteregisteredmodel) | **DELETE** /models/{full_name} | Delete a specified registered model. |
*RegisteredModelsApi* | [**getRegisteredModel**](Apis/RegisteredModelsApi.md#getregisteredmodel) | **GET** /models/{full_name} | Get a specified registered model |
*RegisteredModelsApi* | [**listRegisteredModels**](Apis/RegisteredModelsApi.md#listregisteredmodels) | **GET** /models | List models |
*RegisteredModelsApi* | [**updateRegisteredModel**](Apis/RegisteredModelsApi.md#updateregisteredmodel) | **PATCH** /models/{full_name} | Update a registered model |
| *SchemasApi* | [**createSchema**](Apis/SchemasApi.md#createschema) | **POST** /schemas | Create a schema |
*SchemasApi* | [**deleteSchema**](Apis/SchemasApi.md#deleteschema) | **DELETE** /schemas/{full_name} | Delete a schema |
*SchemasApi* | [**getSchema**](Apis/SchemasApi.md#getschema) | **GET** /schemas/{full_name} | Get a schema |
*SchemasApi* | [**listSchemas**](Apis/SchemasApi.md#listschemas) | **GET** /schemas | List schemas |
*SchemasApi* | [**updateSchema**](Apis/SchemasApi.md#updateschema) | **PATCH** /schemas/{full_name} | Update a schema |
| *SnippetsApi* | [**getSnippet**](Apis/SnippetsApi.md#getsnippet) | **GET** /knowledge/snippets/{snippet_id} | Get a snippet |
*SnippetsApi* | [**listSnippets**](Apis/SnippetsApi.md#listsnippets) | **GET** /knowledge/snippets | List snippets |
| *TablesApi* | [**createStagingTable**](Apis/TablesApi.md#createstagingtable) | **POST** /staging-tables | Create a staging table |
*TablesApi* | [**createTable**](Apis/TablesApi.md#createtable) | **POST** /tables | Create a table. Only external table creation is supported. WARNING: This API is experimental and will change in future versions.  |
*TablesApi* | [**deleteTable**](Apis/TablesApi.md#deletetable) | **DELETE** /tables/{full_name} | Delete a table |
*TablesApi* | [**getTable**](Apis/TablesApi.md#gettable) | **GET** /tables/{full_name} | Get a table |
*TablesApi* | [**listTables**](Apis/TablesApi.md#listtables) | **GET** /tables | List tables |
*TablesApi* | [**tableExists**](Apis/TablesApi.md#tableexists) | **GET** /tables/{full_name}/exists | Check whether a table exists |
*TablesApi* | [**updateTable**](Apis/TablesApi.md#updatetable) | **PATCH** /tables/{full_name} | Update a table |
| *TagsApi* | [**deleteCatalogTag**](Apis/TagsApi.md#deletecatalogtag) | **DELETE** /catalogs/{full_name}/tags/{tag_key} | Remove a tag from a catalog |
*TagsApi* | [**deleteFunctionTag**](Apis/TagsApi.md#deletefunctiontag) | **DELETE** /functions/{full_name}/tags/{tag_key} | Remove a tag from a function |
*TagsApi* | [**deleteSchemaTag**](Apis/TagsApi.md#deleteschematag) | **DELETE** /schemas/{full_name}/tags/{tag_key} | Remove a tag from a schema |
*TagsApi* | [**deleteTableTag**](Apis/TagsApi.md#deletetabletag) | **DELETE** /tables/{full_name}/tags/{tag_key} | Remove a tag from a table |
*TagsApi* | [**getCatalogTags**](Apis/TagsApi.md#getcatalogtags) | **GET** /catalogs/{full_name}/tags | List the tags of a catalog |
*TagsApi* | [**getFunctionTags**](Apis/TagsApi.md#getfunctiontags) | **GET** /functions/{full_name}/tags | List the tags of a function |
*TagsApi* | [**getSchemaTags**](Apis/TagsApi.md#getschematags) | **GET** /schemas/{full_name}/tags | List the tags of a schema |
*TagsApi* | [**getTableTags**](Apis/TagsApi.md#gettabletags) | **GET** /tables/{full_name}/tags | List the tags of a table |
*TagsApi* | [**listTags**](Apis/TagsApi.md#listtags) | **GET** /tags | Find tag assignments |
*TagsApi* | [**setCatalogTag**](Apis/TagsApi.md#setcatalogtag) | **PUT** /catalogs/{full_name}/tags/{tag_key} | Assign a tag to a catalog |
*TagsApi* | [**setFunctionTag**](Apis/TagsApi.md#setfunctiontag) | **PUT** /functions/{full_name}/tags/{tag_key} | Assign a tag to a function |
*TagsApi* | [**setSchemaTag**](Apis/TagsApi.md#setschematag) | **PUT** /schemas/{full_name}/tags/{tag_key} | Assign a tag to a schema |
*TagsApi* | [**setTableTag**](Apis/TagsApi.md#settabletag) | **PUT** /tables/{full_name}/tags/{tag_key} | Assign a tag to a table |
| *TemporaryCredentialsApi* | [**generateTemporaryModelVersionCredentials**](Apis/TemporaryCredentialsApi.md#generatetemporarymodelversioncredentials) | **POST** /temporary-model-version-credentials | Generate temporary model version credentials. These credentials are used by clients to write and retrieve model artifacts from the model versions external storage location. |
*TemporaryCredentialsApi* | [**generateTemporaryPathCredentials**](Apis/TemporaryCredentialsApi.md#generatetemporarypathcredentials) | **POST** /temporary-path-credentials | Generate temporary path credentials. |
*TemporaryCredentialsApi* | [**generateTemporaryTableCredentials**](Apis/TemporaryCredentialsApi.md#generatetemporarytablecredentials) | **POST** /temporary-table-credentials | Generate temporary table credentials. |
*TemporaryCredentialsApi* | [**generateTemporaryVolumeCredentials**](Apis/TemporaryCredentialsApi.md#generatetemporaryvolumecredentials) | **POST** /temporary-volume-credentials | Generate temporary volume credentials. |
| *VolumesApi* | [**createVolume**](Apis/VolumesApi.md#createvolume) | **POST** /volumes | Create a Volume |
*VolumesApi* | [**deleteVolume**](Apis/VolumesApi.md#deletevolume) | **DELETE** /volumes/{name} | Delete a Volume |
*VolumesApi* | [**getVolume**](Apis/VolumesApi.md#getvolume) | **GET** /volumes/{name} | Get a Volume |
*VolumesApi* | [**listVolumes**](Apis/VolumesApi.md#listvolumes) | **GET** /volumes | List Volumes |
*VolumesApi* | [**updateVolume**](Apis/VolumesApi.md#updatevolume) | **PATCH** /volumes/{name} | Update a Volume |


<a name="documentation-for-models"></a>
## Documentation for Models

 - [AssetLinkCategory](./Models/AssetLinkCategory.md)
 - [AwsCredentials](./Models/AwsCredentials.md)
 - [AwsIamRoleRequest](./Models/AwsIamRoleRequest.md)
 - [AwsIamRoleResponse](./Models/AwsIamRoleResponse.md)
 - [AzureUserDelegationSAS](./Models/AzureUserDelegationSAS.md)
 - [CatalogInfo](./Models/CatalogInfo.md)
 - [ColumnInfo](./Models/ColumnInfo.md)
 - [ColumnInfos](./Models/ColumnInfos.md)
 - [ColumnTypeName](./Models/ColumnTypeName.md)
 - [CreateCatalog](./Models/CreateCatalog.md)
 - [CreateCredentialRequest](./Models/CreateCredentialRequest.md)
 - [CreateDomain](./Models/CreateDomain.md)
 - [CreateExternalLocation](./Models/CreateExternalLocation.md)
 - [CreateFunction](./Models/CreateFunction.md)
 - [CreateFunctionRequest](./Models/CreateFunctionRequest.md)
 - [CreateModelVersion](./Models/CreateModelVersion.md)
 - [CreateRegisteredModel](./Models/CreateRegisteredModel.md)
 - [CreateSchema](./Models/CreateSchema.md)
 - [CreateStagingTable](./Models/CreateStagingTable.md)
 - [CreateTable](./Models/CreateTable.md)
 - [CreateTag](./Models/CreateTag.md)
 - [CreateVolumeRequestContent](./Models/CreateVolumeRequestContent.md)
 - [CredentialInfo](./Models/CredentialInfo.md)
 - [CredentialPurpose](./Models/CredentialPurpose.md)
 - [DataSourceFormat](./Models/DataSourceFormat.md)
 - [DeltaCommit](./Models/DeltaCommit.md)
 - [DeltaCommitInfo](./Models/DeltaCommitInfo.md)
 - [DeltaCommitMetadataProperties](./Models/DeltaCommitMetadataProperties.md)
 - [DeltaGetCommits](./Models/DeltaGetCommits.md)
 - [DeltaGetCommitsResponse](./Models/DeltaGetCommitsResponse.md)
 - [DeltaMetadata](./Models/DeltaMetadata.md)
 - [DeltaUniform](./Models/DeltaUniform.md)
 - [DeltaUniformIceberg](./Models/DeltaUniformIceberg.md)
 - [Dependency](./Models/Dependency.md)
 - [DependencyList](./Models/DependencyList.md)
 - [Domain](./Models/Domain.md)
 - [DomainIcon](./Models/DomainIcon.md)
 - [ExternalLocationInfo](./Models/ExternalLocationInfo.md)
 - [ExternalLocationSettings](./Models/ExternalLocationSettings.md)
 - [FinalizeModelVersion](./Models/FinalizeModelVersion.md)
 - [FunctionDependency](./Models/FunctionDependency.md)
 - [FunctionInfo](./Models/FunctionInfo.md)
 - [FunctionParameterInfo](./Models/FunctionParameterInfo.md)
 - [FunctionParameterInfos](./Models/FunctionParameterInfos.md)
 - [FunctionParameterMode](./Models/FunctionParameterMode.md)
 - [FunctionParameterType](./Models/FunctionParameterType.md)
 - [GcpOauthToken](./Models/GcpOauthToken.md)
 - [GcpServiceAccountKeyRequest](./Models/GcpServiceAccountKeyRequest.md)
 - [GcpServiceAccountKeyResponse](./Models/GcpServiceAccountKeyResponse.md)
 - [GenerateTemporaryModelVersionCredential](./Models/GenerateTemporaryModelVersionCredential.md)
 - [GenerateTemporaryPathCredential](./Models/GenerateTemporaryPathCredential.md)
 - [GenerateTemporaryTableCredential](./Models/GenerateTemporaryTableCredential.md)
 - [GenerateTemporaryVolumeCredential](./Models/GenerateTemporaryVolumeCredential.md)
 - [GetMetastoreSummaryResponse](./Models/GetMetastoreSummaryResponse.md)
 - [KnowledgeSource](./Models/KnowledgeSource.md)
 - [ListCatalogsResponse](./Models/ListCatalogsResponse.md)
 - [ListCredentialsResponse](./Models/ListCredentialsResponse.md)
 - [ListDomainsResponse](./Models/ListDomainsResponse.md)
 - [ListExternalLocationsResponse](./Models/ListExternalLocationsResponse.md)
 - [ListFunctionsResponse](./Models/ListFunctionsResponse.md)
 - [ListKnowledgeSourcesResponse](./Models/ListKnowledgeSourcesResponse.md)
 - [ListModelVersionsResponse](./Models/ListModelVersionsResponse.md)
 - [ListPageAssetLinksResponse](./Models/ListPageAssetLinksResponse.md)
 - [ListPagesResponse](./Models/ListPagesResponse.md)
 - [ListRegisteredModelsResponse](./Models/ListRegisteredModelsResponse.md)
 - [ListSchemasResponse](./Models/ListSchemasResponse.md)
 - [ListSnippetsResponse](./Models/ListSnippetsResponse.md)
 - [ListTablesResponse](./Models/ListTablesResponse.md)
 - [ListTagAssignmentsResponse](./Models/ListTagAssignmentsResponse.md)
 - [ListTagsResponse](./Models/ListTagsResponse.md)
 - [ListVolumesResponseContent](./Models/ListVolumesResponseContent.md)
 - [MergeItem](./Models/MergeItem.md)
 - [MergeKnowledgeSourceItemsRequest](./Models/MergeKnowledgeSourceItemsRequest.md)
 - [MergeKnowledgeSourceItemsResponse](./Models/MergeKnowledgeSourceItemsResponse.md)
 - [MergeOutcome](./Models/MergeOutcome.md)
 - [MergeResult](./Models/MergeResult.md)
 - [ModelVersionInfo](./Models/ModelVersionInfo.md)
 - [ModelVersionOperation](./Models/ModelVersionOperation.md)
 - [ModelVersionStatus](./Models/ModelVersionStatus.md)
 - [Page](./Models/Page.md)
 - [PageAssetLink](./Models/PageAssetLink.md)
 - [PageAssetType](./Models/PageAssetType.md)
 - [PageDataMapping](./Models/PageDataMapping.md)
 - [PageState](./Models/PageState.md)
 - [PageType](./Models/PageType.md)
 - [PathOperation](./Models/PathOperation.md)
 - [PermissionsChange](./Models/PermissionsChange.md)
 - [PermissionsList](./Models/PermissionsList.md)
 - [PrincipalType](./Models/PrincipalType.md)
 - [Privilege](./Models/Privilege.md)
 - [PrivilegeAssignment](./Models/PrivilegeAssignment.md)
 - [PropertyDatatype](./Models/PropertyDatatype.md)
 - [RegisteredModelInfo](./Models/RegisteredModelInfo.md)
 - [RelationshipCardinality](./Models/RelationshipCardinality.md)
 - [S3CompatibleAccessKeyRequest](./Models/S3CompatibleAccessKeyRequest.md)
 - [S3CompatibleAccessKeyResponse](./Models/S3CompatibleAccessKeyResponse.md)
 - [S3CompatibleSettings](./Models/S3CompatibleSettings.md)
 - [SchemaInfo](./Models/SchemaInfo.md)
 - [SecurableTagAssignment](./Models/SecurableTagAssignment.md)
 - [SecurableType](./Models/SecurableType.md)
 - [Snippet](./Models/Snippet.md)
 - [SnippetAssetLink](./Models/SnippetAssetLink.md)
 - [SnippetAssetType](./Models/SnippetAssetType.md)
 - [SnippetContent](./Models/SnippetContent.md)
 - [StagingTableInfo](./Models/StagingTableInfo.md)
 - [SyncRun](./Models/SyncRun.md)
 - [SyncRunState](./Models/SyncRunState.md)
 - [TableDependency](./Models/TableDependency.md)
 - [TableExistsResponse](./Models/TableExistsResponse.md)
 - [TableInfo](./Models/TableInfo.md)
 - [TableOperation](./Models/TableOperation.md)
 - [TableType](./Models/TableType.md)
 - [TagAssignment](./Models/TagAssignment.md)
 - [TagSource](./Models/TagSource.md)
 - [TemporaryCredentials](./Models/TemporaryCredentials.md)
 - [UpdateCatalog](./Models/UpdateCatalog.md)
 - [UpdateCredentialRequest](./Models/UpdateCredentialRequest.md)
 - [UpdateDomain](./Models/UpdateDomain.md)
 - [UpdateExternalLocation](./Models/UpdateExternalLocation.md)
 - [UpdateFunction](./Models/UpdateFunction.md)
 - [UpdateModelVersion](./Models/UpdateModelVersion.md)
 - [UpdatePermissions](./Models/UpdatePermissions.md)
 - [UpdateRegisteredModel](./Models/UpdateRegisteredModel.md)
 - [UpdateSchema](./Models/UpdateSchema.md)
 - [UpdateTable](./Models/UpdateTable.md)
 - [UpdateVolumeRequestContent](./Models/UpdateVolumeRequestContent.md)
 - [VolumeInfo](./Models/VolumeInfo.md)
 - [VolumeOperation](./Models/VolumeOperation.md)
 - [VolumeType](./Models/VolumeType.md)


<a name="documentation-for-authorization"></a>
## Documentation for Authorization

All endpoints do not require authorization.
