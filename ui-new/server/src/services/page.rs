use serde_json::{json, Map, Value};

use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};

use super::{knowledge_filter_clause, knowledge_page_query, page_state_name, UiRpc};
use crate::mapping;
use crate::proto::uc::v1::*;
use crate::typed_pages;
use crate::upstream::path_segment;

#[protovalidate_buffa::connect_impl]
impl PageService for UiRpc {
    async fn list_pages(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListPagesRequest>,
    ) -> ServiceResult<ListPagesResponse> {
        let mut query = knowledge_page_query(&request.page);
        let mut clauses = Vec::new();
        if let Some(domain) = request.domain {
            clauses.push(knowledge_filter_clause("domain", domain));
        }
        if let Some(state) = request.state {
            clauses.push(format!("state = \"{}\"", page_state_name(state)?));
        }
        typed_pages::append_filter_clauses(&mut clauses, &request)?;
        if !clauses.is_empty() {
            query.push(("filter", clauses.join(" AND ")));
        }
        let value = self.upstream.get(&ctx, "/knowledge/pages", query).await?;
        let pages = mapping::required_array(&value, "pages")?
            .iter()
            .map(mapping::page_summary)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListPagesResponse {
            pages,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn get_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetPageRequest>,
    ) -> ServiceResult<GetPageResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &format!("/knowledge/pages/{}", path_segment(request.page_id)),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(GetPageResponse {
            page: mapping::page_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn create_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreatePageRequest>,
    ) -> ServiceResult<CreatePageResponse> {
        let mut query = Vec::new();
        if let Some(request_id) = request.request_id {
            query.push(("request_id", request_id.to_string()));
        }
        let mut body = Map::new();
        body.insert("domain".to_string(), json!(request.domain));
        body.insert("display_name".to_string(), json!(request.display_name));
        if let Some(body_text) = request.body {
            body.insert("body".to_string(), json!(body_text));
        }
        let synonyms: Vec<_> = request.synonyms.iter().map(|v| v.to_string()).collect();
        if !synonyms.is_empty() {
            body.insert("synonyms".to_string(), json!(synonyms));
        }
        if let Some(description) = request.description {
            body.insert("description".to_string(), json!(description));
        }
        if let Some(state) = request.state {
            body.insert("state".to_string(), json!(page_state_name(state)?));
        }
        typed_pages::append_create_fields(&mut body, &request)?;
        let value = self
            .upstream
            .post(&ctx, "/knowledge/pages", query, Value::Object(body))
            .await?;
        Ok(Response::new(CreatePageResponse {
            page: mapping::page_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn update_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UpdatePageRequest>,
    ) -> ServiceResult<UpdatePageResponse> {
        // The mask names the set fields in the `Page` field order the API
        // documents; each also carries its new value in the body.
        let mut mask = Vec::new();
        let mut body = Map::new();
        if let Some(display_name) = request.display_name {
            mask.push("display_name");
            body.insert("display_name".to_string(), json!(display_name));
        }
        if let Some(body_text) = request.body {
            mask.push("body");
            body.insert("body".to_string(), json!(body_text));
        }
        if request.synonyms.is_set() {
            mask.push("synonyms");
            body.insert(
                "synonyms".to_string(),
                json!(request
                    .synonyms
                    .values
                    .iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()),
            );
        }
        if let Some(description) = request.description {
            mask.push("description");
            body.insert("description".to_string(), json!(description));
        }
        if let Some(state) = request.state {
            mask.push("state");
            body.insert("state".to_string(), json!(page_state_name(state)?));
        }
        typed_pages::append_update_fields(&mut body, &mut mask, &request)?;
        let value = self
            .upstream
            .patch(
                &ctx,
                &format!("/knowledge/pages/{}", path_segment(request.page_id)),
                vec![("update_mask", mask.join(","))],
                Value::Object(body),
            )
            .await?;
        Ok(Response::new(UpdatePageResponse {
            page: mapping::page_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn delete_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeletePageRequest>,
    ) -> ServiceResult<DeletePageResponse> {
        self.upstream
            .delete(
                &ctx,
                &format!("/knowledge/pages/{}", path_segment(request.page_id)),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(DeletePageResponse::default()))
    }

    async fn list_page_asset_links(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListPageAssetLinksRequest>,
    ) -> ServiceResult<ListPageAssetLinksResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &asset_links_path(&request.page_id, request.category),
                knowledge_page_query(&request.page),
            )
            .await?;
        let asset_links = mapping::required_array(&value, "asset_links")?
            .iter()
            .map(mapping::page_asset_link)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListPageAssetLinksResponse {
            asset_links,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn create_page_asset_link(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreatePageAssetLinkRequest>,
    ) -> ServiceResult<CreatePageAssetLinkResponse> {
        let scope = request.asset_scope_id.unwrap_or_default();
        let asset_scope_id = if scope.is_empty() {
            let summary = self
                .upstream
                .get(&ctx, "/metastore_summary", Vec::new())
                .await?;
            summary
                .get("metastore_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| ConnectError::internal("Metastore summary is missing metastore_id"))?
                .to_string()
        } else {
            scope.to_string()
        };
        let value = self
            .upstream
            .post(
                &ctx,
                &asset_links_path(&request.page_id, request.category),
                Vec::new(),
                json!({
                    "asset_type": request.asset_type,
                    "asset_scope_id": asset_scope_id,
                    "asset_id": request.asset_id,
                }),
            )
            .await?;
        Ok(Response::new(CreatePageAssetLinkResponse {
            asset_link: mapping::page_asset_link(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn delete_page_asset_link(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeletePageAssetLinkRequest>,
    ) -> ServiceResult<DeletePageAssetLinkResponse> {
        self.upstream
            .delete(
                &ctx,
                &format!(
                    "{}/{}",
                    asset_links_path(&request.page_id, request.category),
                    path_segment(request.link_id)
                ),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(DeletePageAssetLinkResponse::default()))
    }
}

/// The asset-links collection of one page and one category.
fn asset_links_path(page_id: &str, category: &str) -> String {
    format!(
        "/knowledge/pages/{}/asset-link-categories/{}/asset-links",
        path_segment(page_id),
        path_segment(category)
    )
}
