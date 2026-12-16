# KnowledgeExportApi

All URIs are relative to *http://localhost:8080/api/2.1/unity-catalog*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**exportKnowledge**](KnowledgeExportApi.md#exportKnowledge) | **GET** /knowledge/export | Export the knowledge catalog as Turtle |


<a name="exportKnowledge"></a>
# **exportKnowledge**
> String exportKnowledge(filter, page\_token, format)

Export the knowledge catalog as Turtle

    Exports the knowledge catalog as RDF Turtle (media type text/turtle). Needs a metastore admin; with authorization off, it is allowed. The export covers domains, pages (typed pages with their OWL mapping) and page asset links. Snippets and sources are left out. The uc: vocabulary is https://unitycatalog.io/ns/knowledge#; its RDFS definitions are in api/knowledge-vocabulary.ttl. The standard link predicates are accompanied by uc:assetLink blank nodes, with uc:asset, uc:category, uc:assetType, uc:assetScopeId and other link content fields. Typed pages use OWL classes and properties, readable domain/range references and uc:mapsTo asset mappings. Every known page type has a uc:pageType individual; typed pages also retain their OWL type. If a typed reference is dropped (its page is gone), its predicate is omitted while the rest of the page remains. Explicit relationship cardinality has a uc:cardinality individual and applicable OWL characteristics; axioms are carried as a uc:axioms literal, not inserted as graph syntax. Page link IDs and creation times are not exported. The final uc:ExportPage statement carries uc:nextPageToken when more remains. The server.knowledge.iri-base setting defaults to urn:unitycatalog:{metastore_id}: when unset or blank. The server expands {metastore_id} in configured values and validates at startup that the resulting base is an absolute IRI ending with &#39;:&#39;, &#39;/&#39; or &#39;#&#39;. 

### Parameters

|Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **filter** | **String**| A filter over the export, by domain or page_type, such as domain &#x3D; \&quot;domains/finance\&quot; AND page_type &#x3D; \&quot;CLASS\&quot;. page_type is DEFAULT, CLASS, PROPERTY or RELATIONSHIP; an invalid page_type is INVALID_ARGUMENT.  | [optional] [default to null] |
| **page\_token** | **String**| Opaque pagination token to the next page, from the ExportPage statement of the previous page. A token is bound to the filter.  | [optional] [default to null] |
| **format** | **String**| The output format. TURTLE is the only format.  | [optional] [default to TURTLE] [enum: TURTLE] |

### Return type

**String**

### Authorization

No authorization required

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: text/turtle

