use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};

use super::{knowledge_page_query, UiRpc};
use crate::mapping;
use crate::proto::uc::v1::*;
use crate::upstream::path_segment;

#[protovalidate_buffa::connect_impl]
impl KnowledgeService for UiRpc {
    async fn list_knowledge_sources(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListKnowledgeSourcesRequest>,
    ) -> ServiceResult<ListKnowledgeSourcesResponse> {
        let query = knowledge_page_query(&request.page);
        let value = self.upstream.get(&ctx, "/knowledge/sources", query).await?;
        let sources = mapping::required_array(&value, "sources")?
            .iter()
            .map(mapping::knowledge_source)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListKnowledgeSourcesResponse {
            sources,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn get_knowledge_source(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetKnowledgeSourceRequest>,
    ) -> ServiceResult<GetKnowledgeSourceResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &format!("/knowledge/sources/{}", path_segment(request.source_id)),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(GetKnowledgeSourceResponse {
            source: mapping::knowledge_source(&value)?.into(),
            ..Default::default()
        }))
    }
}
