use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};

use super::{knowledge_filter_clause, knowledge_page_query, UiRpc};
use crate::mapping;
use crate::proto::uc::v1::*;
use crate::upstream::path_segment;

#[protovalidate_buffa::connect_impl]
impl SnippetService for UiRpc {
    async fn list_snippets(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListSnippetsRequest>,
    ) -> ServiceResult<ListSnippetsResponse> {
        let mut query = knowledge_page_query(&request.page);
        let filter = &request.filter;
        let clauses: Vec<_> = [
            ("domain", filter.domain),
            ("table", filter.table),
            ("source", filter.source),
        ]
        .into_iter()
        .filter_map(|(field, value)| value.map(|value| knowledge_filter_clause(field, value)))
        .collect();
        if !clauses.is_empty() {
            query.push(("filter", clauses.join(" AND ")));
        }
        let value = self
            .upstream
            .get(&ctx, "/knowledge/snippets", query)
            .await?;
        let snippets = mapping::required_array(&value, "snippets")?
            .iter()
            .map(mapping::snippet_info)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListSnippetsResponse {
            snippets,
            page: mapping::page(&value).into(),
            ..Default::default()
        }))
    }

    async fn get_snippet(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetSnippetRequest>,
    ) -> ServiceResult<GetSnippetResponse> {
        let value = self
            .upstream
            .get(
                &ctx,
                &format!("/knowledge/snippets/{}", path_segment(request.snippet_id)),
                Vec::new(),
            )
            .await?;
        Ok(Response::new(GetSnippetResponse {
            snippet: mapping::snippet_info(&value)?.into(),
            ..Default::default()
        }))
    }
}
