use std::collections::HashSet;

use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};

use super::{knowledge_page_query, UiRpc};
use crate::mapping;
use crate::proto::uc::v1::*;
use crate::upstream::path_segment;

/// The page size the bridge asks `/tags` for while draining assignments.
const TAG_PAGE_SIZE: i32 = 100;

/// The securable types a domain's asset list keeps. The UI lists what it can describe.
/// UC serves views and metric views from its table resource, so they arrive
/// with securable type `table`.
fn is_listed_asset(securable_type: &str) -> bool {
    matches!(securable_type, "catalog" | "schema" | "table" | "function")
}

#[protovalidate_buffa::connect_impl]
impl DomainService for UiRpc {
    async fn create_domain(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateDomainRequest>,
    ) -> ServiceResult<CreateDomainResponse> {
        let mut query = Vec::new();
        if !request.domain_id.is_empty() {
            query.push(("domain_id", request.domain_id.to_string()));
        }
        let value = self
            .upstream
            .post(
                &ctx,
                "/domains",
                query,
                serde_json::json!({"tag_key": request.tag_key}),
            )
            .await?;
        Ok(Response::new(CreateDomainResponse {
            domain: mapping::domain_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn list_domains(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListDomainsRequest>,
    ) -> ServiceResult<ListDomainsResponse> {
        let value = self
            .upstream
            .get(&ctx, "/domains", knowledge_page_query(&request.page))
            .await?;
        let domains = mapping::required_array(&value, "domains")?
            .iter()
            .map(mapping::domain_info)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListDomainsResponse {
            domains,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn get_domain(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetDomainRequest>,
    ) -> ServiceResult<GetDomainResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &format!("/domains/{}", path_segment(request.domain_id)),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(GetDomainResponse {
            domain: mapping::domain_info(&value)?.into(),
            ..Default::default()
        }))
    }

    async fn list_domain_assets(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListDomainAssetsRequest>,
    ) -> ServiceResult<ListDomainAssetsResponse> {
        let domain = self
            .upstream
            .get(
                &ctx,
                &format!("/domains/{}", path_segment(request.domain_id)),
                Vec::new(),
            )
            .await?;
        let tag_key = mapping::domain_info(&domain)?.tag_key;

        // Membership is find-by-tag. Drain the direct assignment list and deduplicate it.
        let mut assets: Vec<DomainAsset> = Vec::new();
        let mut seen = HashSet::new();
        let mut page_token = String::new();
        loop {
            let mut query = vec![
                ("tag_key", tag_key.clone()),
                ("max_results", TAG_PAGE_SIZE.to_string()),
            ];
            if !page_token.is_empty() {
                query.push(("page_token", page_token.clone()));
            }
            let value = self.upstream.get(&ctx, "/tags", query).await?;
            for assignment in mapping::required_array(&value, "assignments")? {
                let asset = mapping::domain_asset(assignment)?;
                if !is_listed_asset(&asset.securable_type) {
                    continue;
                }
                let key = (asset.securable_type.clone(), asset.full_name.clone());
                if seen.insert(key) {
                    assets.push(asset);
                }
            }
            let next = mapping::page(&value).next_page_token;
            if next.is_empty() {
                break;
            }
            // A paging loop that repeats a token would drain forever.
            if next == page_token {
                return Err(ConnectError::internal(
                    "Unity Catalog repeated a tags page token",
                ));
            }
            page_token = next;
        }
        Ok(Response::new(ListDomainAssetsResponse {
            assets,
            ..Default::default()
        }))
    }
}
